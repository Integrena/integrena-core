"""Co-located CQRS command and use case for creating a connection."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from api.application.connections._shared import (
    DEFAULT_ALLOWED_CONNECTION_CATEGORIES,
    append_connection_audit,
    require_aware_now,
    store_unavailable,
    utc_now,
)
from api.application.connections._validation import (
    effective_allow_http,
    validate_cert_root_containment,
    validate_connection_url,
    validate_kafka_create_or_update_policy,
)
from api.ports import AuthenticatedOperator, PlatformOpsStorePort
from audit import PlatformAuditAction
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
)
from security import SsrfPolicy
from seedwork import ConflictError, DomainError, JsonDict, Result, ValidationError


@dataclass(frozen=True)
class CreateConnectionCommand:
    slug: str
    name: str
    category: str
    vendor: str
    protocol: ConnectionProtocol
    endpoint_url: str
    auth_type: ConnectionAuthType = ConnectionAuthType.NONE
    secret_ref: str | None = None
    mtls_cert_path: str | None = None
    public_config_json: JsonDict | None = None


class CreateConnectionUseCase:
    """Create a new endpoint connection (SSRF URL checked, secret_ref only, audited)."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        ops_store: PlatformOpsStorePort | None = None,
        allow_http_endpoints: bool = False,
        allowed_cert_root: Path | None = None,
        ssrf_policy: SsrfPolicy | None = None,
        allowed_categories: frozenset[str] = DEFAULT_ALLOWED_CONNECTION_CATEGORIES,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = connection_repo
        self._ops_store = ops_store
        self._allow_http = allow_http_endpoints
        self._allowed_cert_root = allowed_cert_root
        self._ssrf_policy = ssrf_policy
        self._allowed_categories = frozenset(
            c.strip().upper() for c in allowed_categories if c.strip()
        )
        self._clock = clock

    async def execute(
        self,
        cmd: CreateConnectionCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[ConnectionSpec, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())

        clean_category = cmd.category.strip().upper()
        if clean_category not in self._allowed_categories:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_CONNECTION_CATEGORY",
                    message=f"Connection category '{cmd.category}' is not enabled in this cell.",
                    remediation_hint=(
                        "Choose a platform connection category or enable the vertical solution "
                        "plugin providing that category."
                    ),
                )
            )

        url_res = validate_connection_url(
            cmd.endpoint_url,
            allow_http=self._allow_http,
            protocol=cmd.protocol,
            ssrf_policy=self._ssrf_policy,
        )
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())

        existing = await self._repo.get_by_slug(cmd.slug.strip().lower())
        if existing is not None:
            return Result.fail(
                ConflictError(
                    code="CONNECTION_SLUG_EXISTS",
                    message=f"A connection with slug '{existing.slug}' already exists.",
                    remediation_hint="Choose a distinct connection slug.",
                )
            )

        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        spec_res = ConnectionSpec.create(
            slug=cmd.slug,
            name=cmd.name,
            category=clean_category,
            vendor=cmd.vendor,
            protocol=cmd.protocol,
            endpoint_url=url_res.unwrap(),
            auth_type=cmd.auth_type,
            secret_ref=cmd.secret_ref,
            mtls_cert_path=cmd.mtls_cert_path,
            public_config_json=cmd.public_config_json,
            now_utc=now,
        )
        if spec_res.is_err:
            return Result.fail(spec_res.unwrap_err())
        spec = spec_res.unwrap()
        kafka_policy_res = validate_kafka_create_or_update_policy(
            spec.protocol,
            spec.auth_type,
            spec.public_config_json,
            allow_http=effective_allow_http(
                allow_http=self._allow_http,
                ssrf_policy=self._ssrf_policy,
            ),
        )
        if kafka_policy_res.is_err:
            return Result.fail(kafka_policy_res.unwrap_err())
        cert_root_res = validate_cert_root_containment(
            spec.mtls_cert_path, allowed_cert_root=self._allowed_cert_root
        )
        if cert_root_res.is_err:
            return Result.fail(cert_root_res.unwrap_err())

        audit_res = await append_connection_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_CREATE,
            resource_type="connection",
            resource_id=spec.id,
            reason=f"Created {spec.category} connection '{spec.name}' ({spec.vendor})",
            metadata={"slug": spec.slug, "vendor": spec.vendor},
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        saved_res = await self._repo.save_connection(spec)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())
