"""Focused SRP unit tests for Connections OAuth2 token lifecycle and upstream error isolation."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from api.application.connections import (
    DiscoverConnectionEntitiesUseCase,
    TestConnectionUseCase,
    UpdateConnectionCommand,
    UpdateConnectionUseCase,
)
from api.ports import AuthenticatedOperator
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionTestStatus,
    DiscoveredEntitySchema,
    EntityBatchPage,
)
from energy_canonical import ConnectionCategory
from http_client import DistributedOAuth2TokenManager, HttpAuthExpiredError, OAuth2TokenRecord
from security import SsrfPolicy
from seedwork import AuthorizationError, DomainError, ErrorCategory, InternalError, Result

from ._connection_test_fakes import (
    FakeSecretProvider,
    InMemoryConnectionRepo,
    InMemoryOAuth2TokenStore,
)
from ._fakes import InMemoryOpsStore

_NOW = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
_OAUTH_SECRET_JSON = json.dumps(
    {
        "token_url": "http://127.0.0.1:9100/oauth/token",
        "client_id": "cid",
        "client_secret": "csec",
    }
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_update_connection_evicts_cached_oauth2_token_on_secret_change() -> None:
    repo = InMemoryConnectionRepo()
    spec = ConnectionSpec.create(
        slug="sap-oauth-evict",
        name="SAP OAuth",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.internal/api",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="sap_secret_v1",
        now_utc=_NOW,
    ).unwrap()
    await repo.save_connection(spec)
    token_store = InMemoryOAuth2TokenStore(
        OAuth2TokenRecord(
            connection_id=spec.id,
            access_token="cached-v1-token",
            expires_at_utc=_NOW + timedelta(hours=1),
            updated_at_utc=_NOW,
        )
    )
    operator = AuthenticatedOperator(
        subject="op-1",
        email="op@utility.local",
        actor_type=ActorType.HUMAN,
        org_unit_id="opco_root",
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
        ),
    )
    uc = UpdateConnectionUseCase(
        connection_repo=repo,
        ops_store=InMemoryOpsStore(),
        oauth2_token_store=token_store,
        clock=lambda: _NOW,
    )

    name_only = await uc.execute(
        UpdateConnectionCommand(connection_id=spec.id, name="SAP OAuth Renamed"),
        operator=operator,
    )
    assert name_only.is_ok
    assert await token_store.get_token(spec.id) is not None
    assert token_store.deleted_ids == []

    rotated_secret = await uc.execute(
        UpdateConnectionCommand(connection_id=spec.id, secret_ref="sap_secret_v2"),
        operator=operator,
    )
    assert rotated_secret.is_ok
    assert await token_store.get_token(spec.id) is None
    assert token_store.deleted_ids == [spec.id]


class _BaseDiscoveryStub:
    async def test_connection(
        self, endpoint_url: str, *, headers: Mapping[str, str] | None = None
    ) -> Result[str, DomainError]:
        _ = (endpoint_url, headers)
        return Result.ok("ok")

    async def discover_entities(
        self, endpoint_url: str, *, vendor: str, headers: Mapping[str, str] | None = None
    ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
        _ = (endpoint_url, vendor, headers)
        return Result.ok(())

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]:
        _ = (endpoint_url, entity_name, cursor, headers)
        return Result.ok(EntityBatchPage(entity_name=entity_name, records=()))


@pytest.mark.unit
@pytest.mark.asyncio
async def test_discover_entities_does_not_rotate_oauth2_token_on_http_403() -> None:
    class _ForbiddenDiscovery(_BaseDiscoveryStub):
        async def discover_entities(
            self, endpoint_url: str, *, vendor: str, headers: Mapping[str, str] | None = None
        ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
            _ = (endpoint_url, vendor, headers)
            return Result.fail(
                AuthorizationError(
                    code="DISCOVERY_AUTH_FAILED",
                    message="HTTP 403 Forbidden",
                    remediation_hint="Grant read scope.",
                )
            )

    repo = InMemoryConnectionRepo()
    spec = ConnectionSpec.create(
        slug="sap-oauth-403",
        name="SAP 403",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/enterprise",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="sap_oauth_json",
        now_utc=_NOW,
    ).unwrap()
    await repo.save_connection(spec)
    token_store = InMemoryOAuth2TokenStore(
        OAuth2TokenRecord(
            connection_id=spec.id,
            access_token="valid-tok-missing-scope",
            expires_at_utc=_NOW + timedelta(hours=1),
            updated_at_utc=_NOW,
        )
    )
    idp_calls = 0

    def _idp_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal idp_calls
        idp_calls += 1
        return httpx.Response(200, json={"access_token": "should-not-mint", "expires_in": 3600})

    secrets = FakeSecretProvider({"sap_oauth_json": _OAUTH_SECRET_JSON})
    async with httpx.AsyncClient(transport=httpx.MockTransport(_idp_handler)) as idp_client:
        oauth2_mgr = DistributedOAuth2TokenManager(
            token_store=token_store,
            http_client=idp_client,
            ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
            clock=lambda: _NOW,
        )
        res = await DiscoverConnectionEntitiesUseCase(
            connection_repo=repo,
            discovery_connector=_ForbiddenDiscovery(),
            secret_provider=secrets,
            oauth2_token_manager=oauth2_mgr,
        ).execute(spec.id)
        assert res.is_err
        assert res.unwrap_err().code == "DISCOVERY_AUTH_FAILED"
        assert idp_calls == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_test_connection_replays_once_after_oauth2_401_rotation() -> None:
    class _RotateOn401ProbeDiscovery(_BaseDiscoveryStub):
        def __init__(self) -> None:
            self.seen_headers: list[str | None] = []

        async def test_connection(
            self, endpoint_url: str, *, headers: Mapping[str, str] | None = None
        ) -> Result[str, DomainError]:
            _ = endpoint_url
            auth = (headers or {}).get("Authorization")
            self.seen_headers.append(auth)
            if auth == "Bearer revoked-tok":
                return Result.fail(
                    HttpAuthExpiredError(
                        code="HTTP_401",
                        message="Token revoked.",
                        remediation_hint="Refresh.",
                        status_code=401,
                    )
                )
            return Result.ok("HTTP 200 OK")

    repo = InMemoryConnectionRepo()
    spec = ConnectionSpec.create(
        slug="sap-oauth-401-probe",
        name="SAP 401 Probe",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/enterprise",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="sap_oauth_json",
        now_utc=_NOW,
    ).unwrap()
    await repo.save_connection(spec)
    token_store = InMemoryOAuth2TokenStore(
        OAuth2TokenRecord(
            connection_id=spec.id,
            access_token="revoked-tok",
            expires_at_utc=_NOW + timedelta(hours=1),
            updated_at_utc=_NOW,
        )
    )

    def _idp_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "fresh-probe-tok", "expires_in": 3600})

    secrets = FakeSecretProvider({"sap_oauth_json": _OAUTH_SECRET_JSON})
    discovery = _RotateOn401ProbeDiscovery()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_idp_handler)) as idp_client:
        oauth2_mgr = DistributedOAuth2TokenManager(
            token_store=token_store,
            http_client=idp_client,
            ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
            clock=lambda: _NOW,
        )
        res = await TestConnectionUseCase(
            connection_repo=repo,
            discovery_connector=discovery,
            secret_provider=secrets,
            oauth2_token_manager=oauth2_mgr,
            clock=lambda: _NOW,
        ).execute(spec.id)
        assert res.is_ok
        assert res.unwrap().status is ConnectionTestStatus.HEALTHY
        assert discovery.seen_headers == ["Bearer revoked-tok", "Bearer fresh-probe-tok"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_discover_connection_isolates_upstream_401_as_upstream_failure() -> None:
    class _Upstream401Discovery(_BaseDiscoveryStub):
        async def discover_entities(
            self, endpoint_url: str, *, vendor: str, headers: Mapping[str, str] | None = None
        ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
            _ = (endpoint_url, vendor, headers)
            return Result.fail(
                HttpAuthExpiredError(
                    code="HTTP_401",
                    message="Remote ERP rejected API key.",
                    remediation_hint="Rotate ERP credential.",
                    status_code=401,
                )
            )

    repo = InMemoryConnectionRepo()
    spec = ConnectionSpec.create(
        slug="sap-static-401",
        name="SAP Static 401",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/enterprise",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref="sap_api_key",
        now_utc=_NOW,
    ).unwrap()
    await repo.save_connection(spec)
    res = await DiscoverConnectionEntitiesUseCase(
        connection_repo=repo,
        discovery_connector=_Upstream401Discovery(),
        secret_provider=FakeSecretProvider({"sap_api_key": "expired-key"}),
    ).execute(spec.id)
    assert res.is_err
    err = res.unwrap_err()
    assert err.category is ErrorCategory.UPSTREAM_FAILURE
    assert err.code == "HTTP_401"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_discover_connection_preserves_internal_error_without_downgrading() -> None:
    class _InternalFailureDiscovery(_BaseDiscoveryStub):
        async def discover_entities(
            self, endpoint_url: str, *, vendor: str, headers: Mapping[str, str] | None = None
        ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
            _ = (endpoint_url, vendor, headers)
            return Result.fail(
                InternalError(
                    code="TOKEN_CIPHER_MISCONFIGURED",
                    message="Internal KDF invariant failure",
                )
            )

    repo = InMemoryConnectionRepo()
    spec = ConnectionSpec.create(
        slug="sap-internal-err",
        name="SAP Internal Error",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/enterprise",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref="sap_api_key",
        now_utc=_NOW,
    ).unwrap()
    await repo.save_connection(spec)
    res = await DiscoverConnectionEntitiesUseCase(
        connection_repo=repo,
        discovery_connector=_InternalFailureDiscovery(),
        secret_provider=FakeSecretProvider({"sap_api_key": "valid-key"}),
    ).execute(spec.id)
    assert res.is_err
    err = res.unwrap_err()
    assert err.category is ErrorCategory.INTERNAL
    assert err.code == "TOKEN_CIPHER_MISCONFIGURED"
