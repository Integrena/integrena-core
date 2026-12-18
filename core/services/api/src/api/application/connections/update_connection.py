"""Co-located CQRS command and use case for updating an existing connection."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import structlog

from api.application.connections._shared import (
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
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
)
from http_client import OAuth2TokenStorePort
from security import SsrfPolicy
from seedwork import UNSET, DomainError, JsonDict, NotFoundError, Result, UnsetType

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class UpdateConnectionCommand:
    connection_id: str
    name: str | None = None
    endpoint_url: str | None = None
    auth_type: ConnectionAuthType | None = None
    secret_ref: str | UnsetType | None = UNSET
    mtls_cert_path: str | UnsetType | None = UNSET
    status: ConnectionStatus | None = None
    public_config_json: JsonDict | None = None


class UpdateConnectionUseCase:
    """Update endpoint settings on an existing utility connection."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        ops_store: PlatformOpsStorePort | None = None,
        oauth2_token_store: OAuth2TokenStorePort | None = None,
        allow_http_endpoints: bool = False,
        allowed_cert_root: Path | None = None,
        ssrf_policy: SsrfPolicy | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = connection_repo
        self._ops_store = ops_store
        self._oauth2_token_store = oauth2_token_store
        self._allow_http = allow_http_endpoints
        self._allowed_cert_root = allowed_cert_root
        self._ssrf_policy = ssrf_policy
        self._clock = clock

    async def execute(
        self,
        cmd: UpdateConnectionCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[ConnectionSpec, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        existing = await self._repo.get_by_id(cmd.connection_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{cmd.connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        next_url = existing.endpoint_url
        if cmd.endpoint_url is not None:
            url_res = validate_connection_url(
                cmd.endpoint_url,
                allow_http=self._allow_http,
                protocol=existing.protocol,
                ssrf_policy=self._ssrf_policy,
            )
            if url_res.is_err:
                return Result.fail(url_res.unwrap_err())
            next_url = url_res.unwrap()

        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        updated_res = existing.with_updates(
            name=cmd.name,
            endpoint_url=next_url,
            auth_type=cmd.auth_type,
            secret_ref=cmd.secret_ref,
            mtls_cert_path=cmd.mtls_cert_path,
            status=cmd.status,
            public_config_json=cmd.public_config_json,
            now_utc=now,
        )
        if updated_res.is_err:
            return Result.fail(updated_res.unwrap_err())
        updated = updated_res.unwrap()
        kafka_policy_res = validate_kafka_create_or_update_policy(
            updated.protocol,
            updated.auth_type,
            updated.public_config_json,
            allow_http=effective_allow_http(
                allow_http=self._allow_http,
                ssrf_policy=self._ssrf_policy,
            ),
        )
        if kafka_policy_res.is_err:
            return Result.fail(kafka_policy_res.unwrap_err())
        cert_root_res = validate_cert_root_containment(
            updated.mtls_cert_path, allowed_cert_root=self._allowed_cert_root
        )
        if cert_root_res.is_err:
            return Result.fail(cert_root_res.unwrap_err())
        audit_res = await append_connection_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_UPDATE,
            resource_type="connection",
            resource_id=updated.id,
            reason=f"Updated connection '{updated.name}'",
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        saved_res = await self._repo.save_connection(updated)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        saved = saved_res.unwrap()

        if self._oauth2_token_store is not None and (
            saved.secret_ref != existing.secret_ref or saved.auth_type != existing.auth_type
        ):
            evict_res = await self._oauth2_token_store.delete_token(existing.id)
            if evict_res.is_err:
                logger.error(
                    "oauth2_token_cache_eviction_failed",
                    connection_id=existing.id,
                    error_code=evict_res.unwrap_err().code,
                )

        return Result.ok(saved)
