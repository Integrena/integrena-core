"""SSRF-hardened Casdoor Management API adapter implementing IdentityProviderAdminPort."""

from __future__ import annotations

import base64

import httpx
import structlog

from identity.adapters._casdoor_helpers import (
    CasdoorAdminOptions,
    CasdoorEndpoint,
    build_sso_provider_payload,
    decode_casdoor_envelope,
    derive_casdoor_username,
    normalize_realm_slug,
)
from identity.domain import (
    EnterpriseSsoConfig,
    ExternalIdentityRef,
    RealmRef,
    SsoProviderKind,
)
from identity.ports import IdentityProviderAdminPort
from security import SsrfPolicy, scrub_string_value
from security.http_ssrf import (
    ResponseTooLargeError,
    SsrfPinnedConnectionError,
    build_ssrf_pinned_http_client,
    read_bounded_response_bytes,
)
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    Result,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)

logger = structlog.get_logger(__name__)


class CasdoorAdminAdapter(IdentityProviderAdminPort):
    """Implements minimal 5-method ``IdentityProviderAdminPort`` via SSRF-pinned Casdoor HTTP calls."""

    def __init__(
        self, *, options: CasdoorAdminOptions, http_client: httpx.AsyncClient | None = None
    ) -> None:
        self._options = options
        self._admin_base = options.admin_endpoint.strip().rstrip("/")
        self._public_issuer = options.public_issuer_url.strip().rstrip("/")
        if not self._admin_base or not self._public_issuer:
            raise ValueError("Casdoor admin_endpoint and public_issuer_url must be non-empty.")
        if http_client is not None:
            self._client = http_client
            self._owns_client = False
        else:
            self._client = build_ssrf_pinned_http_client(
                ssrf_policy=SsrfPolicy(
                    allow_http=options.allow_http,
                    allow_private_ips=options.allow_private_ips,
                ),
                timeout_seconds=options.timeout_seconds,
            )
            self._owns_client = True
        raw_creds = f"{options.client_id}:{options.client_secret}".encode()
        self._auth_header = f"Basic {base64.b64encode(raw_creds).decode('ascii')}"

    async def close(self) -> None:
        """Close the owned underlying SSRF-pinned HTTP client."""
        if self._owns_client:
            await self._client.aclose()

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": self._auth_header,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    async def _request_json(
        self,
        method: str,
        endpoint: str,
        *,
        payload: JsonDict | None = None,
        params: dict[str, str] | None = None,
    ) -> Result[JsonDict, DomainError]:
        url = f"{self._admin_base}{endpoint}"
        try:
            resp = await self._client.request(
                method, url, json=payload, params=params, headers=self._headers()
            )
            raw_bytes = await read_bounded_response_bytes(
                resp, max_bytes=self._options.max_response_bytes
            )
        except SsrfPinnedConnectionError as exc:
            logger.error("casdoor_ssrf_blocked", endpoint=endpoint, code=exc.domain_error.code)
            return Result.fail(exc.domain_error)
        except ResponseTooLargeError as exc:
            logger.error("casdoor_response_too_large", endpoint=endpoint, max_bytes=exc.max_bytes)
            msg = f"Casdoor response exceeded {exc.max_bytes} bytes for {endpoint}."
            return Result.fail(UpstreamFailureError(code="CASDOOR_RESPONSE_TOO_LARGE", message=msg))
        except httpx.TimeoutException as exc:
            logger.error(
                "casdoor_request_timeout", endpoint=endpoint, error=scrub_string_value(str(exc))
            )
            return Result.fail(
                TransientError(code="CASDOOR_TIMEOUT", message=f"Casdoor timeout for {endpoint}.")
            )
        except httpx.HTTPError as exc:
            logger.error(
                "casdoor_transport_error", endpoint=endpoint, error=scrub_string_value(str(exc))
            )
            return Result.fail(
                TransientError(
                    code="CASDOOR_TRANSPORT_ERROR",
                    message=f"Casdoor transport error for {endpoint}.",
                )
            )

        if resp.status_code >= 400:
            logger.error("casdoor_http_error", endpoint=endpoint, status_code=resp.status_code)
            return Result.fail(
                UpstreamFailureError(
                    code="CASDOOR_HTTP_ERROR",
                    message=f"Casdoor returned HTTP {resp.status_code} for {endpoint}.",
                    details={"status_code": resp.status_code, "endpoint": endpoint},
                )
            )
        return decode_casdoor_envelope(raw_bytes, endpoint=endpoint)

    async def _fetch_user_by_subject(
        self, *, realm: str, external_subject: str
    ) -> Result[JsonDict, DomainError]:
        res = await self._request_json(
            "GET",
            CasdoorEndpoint.GET_USER.value,
            params={"userId": external_subject, "owner": realm},
        )
        if res.is_err:
            return Result.fail(res.unwrap_err())
        user_data = res.unwrap().get("data")
        if not isinstance(user_data, dict) or not user_data.get("name"):
            return Result.fail(
                UpstreamFailureError(
                    code="CASDOOR_USER_NOT_FOUND",
                    message=f"Casdoor user '{external_subject}' not found in realm '{realm}'.",
                )
            )
        return Result.ok(user_data)

    async def create_user(
        self, *, realm: str, email: str, display_name: str, initial_password: str | None = None
    ) -> Result[ExternalIdentityRef, DomainError]:
        owner = realm.strip() or self._options.default_organization
        clean_email = email.strip().lower()
        username = derive_casdoor_username(clean_email)
        existing = await self._request_json(
            "GET", CasdoorEndpoint.GET_USER.value, params={"id": f"{owner}/{username}"}
        )
        if existing.is_err:
            return Result.fail(existing.unwrap_err())
        existing_user = existing.unwrap().get("data")
        if isinstance(existing_user, dict) and existing_user.get("id"):
            existing_email = str(existing_user.get("email") or "").strip().lower()
            if existing_email != clean_email:
                return Result.fail(
                    ConflictError(
                        code="CASDOOR_USERNAME_COLLISION",
                        message="Existing Casdoor account email does not match target email.",
                    )
                )
            return Result.ok(
                ExternalIdentityRef(
                    idp_issuer=self._public_issuer,
                    idp_subject=str(existing_user["id"]),
                    idp_realm_name=owner,
                    created=False,
                )
            )

        payload: JsonDict = {
            "owner": owner,
            "name": username,
            "displayName": display_name.strip() or username,
            "email": clean_email,
            "emailVerified": True,
            "type": "normal-user",
            "isForbidden": False,
        }
        if initial_password:
            payload["password"] = initial_password

        created = await self._request_json("POST", CasdoorEndpoint.ADD_USER.value, payload=payload)
        if created.is_err:
            return Result.fail(created.unwrap_err())

        fetched = await self._request_json(
            "GET", CasdoorEndpoint.GET_USER.value, params={"id": f"{owner}/{username}"}
        )
        if fetched.is_err:
            return Result.fail(fetched.unwrap_err())
        user_data = fetched.unwrap().get("data")
        if not isinstance(user_data, dict) or not user_data.get("id"):
            return Result.fail(
                UpstreamFailureError(
                    code="CASDOOR_MISSING_SUBJECT",
                    message="Casdoor created user but did not return canonical user ID.",
                )
            )
        return Result.ok(
            ExternalIdentityRef(
                idp_issuer=self._public_issuer,
                idp_subject=str(user_data["id"]),
                idp_realm_name=owner,
                created=True,
            )
        )

    async def update_user(
        self,
        *,
        realm: str,
        external_subject: str,
        email: str | None = None,
        display_name: str | None = None,
    ) -> Result[None, DomainError]:
        owner = realm.strip() or self._options.default_organization
        fetched = await self._fetch_user_by_subject(realm=owner, external_subject=external_subject)
        if fetched.is_err:
            return Result.fail(fetched.unwrap_err())
        user_doc = dict(fetched.unwrap())
        if email is not None:
            user_doc["email"] = email.strip().lower()
        if display_name is not None:
            user_doc["displayName"] = display_name.strip()
        upd = await self._request_json(
            "POST",
            CasdoorEndpoint.UPDATE_USER.value,
            payload=user_doc,
            params={"id": f"{owner}/{user_doc['name']}"},
        )
        return Result.ok(None) if upd.is_ok else Result.fail(upd.unwrap_err())

    async def set_user_active(
        self, *, realm: str, external_subject: str, active: bool
    ) -> Result[None, DomainError]:
        owner = realm.strip() or self._options.default_organization
        fetched = await self._fetch_user_by_subject(realm=owner, external_subject=external_subject)
        if fetched.is_err:
            return Result.fail(fetched.unwrap_err())
        user_doc = dict(fetched.unwrap())
        user_doc["isForbidden"] = not active
        upd = await self._request_json(
            "POST",
            CasdoorEndpoint.UPDATE_USER.value,
            payload=user_doc,
            params={"id": f"{owner}/{user_doc['name']}"},
        )
        return Result.ok(None) if upd.is_ok else Result.fail(upd.unwrap_err())

    async def delete_user(self, *, realm: str, external_subject: str) -> Result[None, DomainError]:
        owner = realm.strip() or self._options.default_organization
        fetched = await self._fetch_user_by_subject(realm=owner, external_subject=external_subject)
        if fetched.is_err:
            return Result.fail(fetched.unwrap_err())
        deleted = await self._request_json(
            "POST", CasdoorEndpoint.DELETE_USER.value, payload=dict(fetched.unwrap())
        )
        return Result.ok(None) if deleted.is_ok else Result.fail(deleted.unwrap_err())

    async def _ensure_sso_provider(
        self, *, realm_name: str, display_name: str, sso_config: EnterpriseSsoConfig
    ) -> Result[None, DomainError]:
        prov_id = f"{realm_name}/sso_{realm_name}"
        existing = await self._request_json(
            "GET", CasdoorEndpoint.GET_PROVIDER.value, params={"id": prov_id}
        )
        if existing.is_err:
            return Result.fail(existing.unwrap_err())
        if isinstance(existing.unwrap().get("data"), dict):
            return Result.ok(None)
        provider_payload = build_sso_provider_payload(
            realm_name=realm_name,
            display_name=display_name,
            protocol_is_saml=(sso_config.protocol is SsoProviderKind.SAML),
            client_id=sso_config.client_id,
            client_secret=sso_config.client_secret,
            metadata_url=sso_config.metadata_url,
            issuer_url=sso_config.issuer_url,
        )
        prov_res = await self._request_json(
            "POST", CasdoorEndpoint.ADD_PROVIDER.value, payload=provider_payload
        )
        return Result.ok(None) if prov_res.is_ok else Result.fail(prov_res.unwrap_err())

    async def provision_dedicated_enterprise_realm(
        self, *, slug: str, display_name: str, sso_config: EnterpriseSsoConfig | None = None
    ) -> Result[RealmRef, DomainError]:
        clean_slug = normalize_realm_slug(slug)
        if not clean_slug:
            return Result.fail(
                ValidationError(code="INVALID_REALM_SLUG", message="Tenant slug is invalid.")
            )
        realm_name = f"org_{clean_slug}"
        existing = await self._request_json(
            "GET",
            CasdoorEndpoint.GET_ORGANIZATION.value,
            params={"id": f"admin/{realm_name}"},
        )
        if existing.is_err:
            return Result.fail(existing.unwrap_err())

        if not isinstance(existing.unwrap().get("data"), dict):
            org_payload: JsonDict = {
                "owner": "admin",
                "name": realm_name,
                "displayName": display_name.strip() or realm_name,
                "defaultApplication": self._options.default_application,
                "passwordType": "bcrypt",
                "enableSoftDeletion": True,
            }
            created = await self._request_json(
                "POST", CasdoorEndpoint.ADD_ORGANIZATION.value, payload=org_payload
            )
            if created.is_err:
                return Result.fail(created.unwrap_err())

        if sso_config is not None:
            prov_res = await self._ensure_sso_provider(
                realm_name=realm_name, display_name=display_name, sso_config=sso_config
            )
            if prov_res.is_err:
                return Result.fail(prov_res.unwrap_err())

        return Result.ok(
            RealmRef(
                idp_issuer=self._public_issuer, realm_name=realm_name, display_name=display_name
            )
        )


__all__ = ["CasdoorAdminAdapter", "CasdoorAdminOptions"]
