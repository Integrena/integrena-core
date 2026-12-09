"""Pure domain models for self-service utility Connections, Sync Entities, and Sync Runs."""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime

from canonical.enums import (
    CanonicalSyncEntityType,
    ConnectionAuthType,
    ConnectionCategory,
    ConnectionProtocol,
    ConnectionStatus,
    ConnectionTestStatus,
    SyncMode,
    SyncRunStatus,
    SyncTriggerType,
)
from canonical.ids import IdPrefix, generate_id
from canonical.result import DomainError, Result
from canonical.types import JsonDict

_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,62}$")
_SAFE_SECRET_REF_RE = re.compile(r"^[A-Za-z0-9._:/-]{1,256}$")
_AUTH_REQUIRING_SECRET_REF: frozenset[ConnectionAuthType] = frozenset(
    {
        ConnectionAuthType.API_KEY,
        ConnectionAuthType.OAUTH2_CC,
        ConnectionAuthType.HMAC,
    }
)


def _validate_relative_cert_path(raw_path: str | None) -> Result[str | None, DomainError]:
    """Validate that an optional mTLS cert path is strictly relative and free of path traversal."""
    if raw_path is None or not raw_path.strip():
        return Result.ok(None)
    cleaned = raw_path.strip()
    if (
        cleaned.startswith(("/", "\\"))
        or "\\" in cleaned
        or "\x00" in cleaned
        or any(part in ("", ".", "..") for part in cleaned.split("/"))
    ):
        return Result.fail(
            DomainError(
                code="INVALID_MTLS_CERT_PATH",
                message=(
                    f"mTLS certificate path '{cleaned}' must be a clean relative path "
                    "without '..' or leading '/'."
                ),
                remediation_hint="Provide a relative path inside the mounted mTLS directory (e.g. 'client.crt' or 'hes/client.crt').",
                retryable=False,
            )
        )
    return Result.ok(cleaned)


def _validate_secret_ref(
    raw_ref: str | None, *, field_name: str = "secret_ref"
) -> Result[str | None, DomainError]:
    if raw_ref is None or not raw_ref.strip():
        return Result.ok(None)
    cleaned = raw_ref.strip()
    if not _SAFE_SECRET_REF_RE.match(cleaned):
        return Result.fail(
            DomainError(
                code="INVALID_SECRET_REF",
                message=f"{field_name} must be a logical key reference, never a raw secret or whitespace.",
                remediation_hint="Reference a key stored in secret_store (e.g. 'sap_isu_oauth').",
                retryable=False,
            )
        )
    return Result.ok(cleaned)


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ConnectionSpec:
    """Authoritative utility endpoint connection (NERC CIP safe: secret_ref only, never plaintext)."""

    id: str
    slug: str
    name: str
    category: ConnectionCategory
    vendor: str
    protocol: ConnectionProtocol
    endpoint_url: str
    auth_type: ConnectionAuthType = ConnectionAuthType.NONE
    secret_ref: str | None = None
    mtls_cert_path: str | None = None
    status: ConnectionStatus = ConnectionStatus.ACTIVE
    public_config_json: JsonDict = field(default_factory=dict)
    last_tested_at_utc: datetime | None = None
    last_test_status: ConnectionTestStatus | None = None
    created_at_utc: datetime = field(default_factory=_utc_now)
    updated_at_utc: datetime = field(default_factory=_utc_now)

    @classmethod
    def create(
        cls,
        *,
        slug: str,
        name: str,
        category: ConnectionCategory,
        vendor: str,
        protocol: ConnectionProtocol,
        endpoint_url: str,
        auth_type: ConnectionAuthType = ConnectionAuthType.NONE,
        secret_ref: str | None = None,
        mtls_cert_path: str | None = None,
        public_config_json: JsonDict | None = None,
        now_utc: datetime | None = None,
    ) -> Result[ConnectionSpec, DomainError]:
        clean_slug = slug.strip().lower()
        if not _SLUG_RE.match(clean_slug):
            return Result.fail(
                DomainError(
                    code="INVALID_CONNECTION_SLUG",
                    message=(
                        f"Connection slug '{slug}' must be 2-63 lowercase alphanumeric characters, "
                        "hyphens, or underscores."
                    ),
                    remediation_hint="Use a slug like 'sap-isu-prod' or 'landis-west-01'.",
                    retryable=False,
                )
            )
        clean_name = name.strip()
        clean_vendor = vendor.strip().lower()
        clean_url = endpoint_url.strip()
        if not clean_name or not clean_vendor or not clean_url:
            return Result.fail(
                DomainError(
                    code="INVALID_CONNECTION",
                    message="Connection name, vendor, and endpoint_url must be non-empty.",
                    remediation_hint="Provide non-blank connection details.",
                    retryable=False,
                )
            )
        secret_res = _validate_secret_ref(secret_ref, field_name="secret_ref")
        if secret_res.is_err:
            return Result.fail(secret_res.unwrap_err())
        clean_secret_ref = secret_res.unwrap()

        cert_res = _validate_relative_cert_path(mtls_cert_path)
        if cert_res.is_err:
            return Result.fail(cert_res.unwrap_err())
        clean_mtls_cert_path = cert_res.unwrap()

        if auth_type in _AUTH_REQUIRING_SECRET_REF and clean_secret_ref is None:
            return Result.fail(
                DomainError(
                    code="MISSING_SECRET_REF",
                    message=f"auth_type '{auth_type.value}' requires a non-empty secret_ref.",
                    remediation_hint="Provide a logical secret_store key in secret_ref.",
                    retryable=False,
                )
            )
        if auth_type is ConnectionAuthType.MTLS and clean_mtls_cert_path is None:
            return Result.fail(
                DomainError(
                    code="MISSING_MTLS_CERT_PATH",
                    message="auth_type 'MTLS' requires a non-empty relative mtls_cert_path.",
                    remediation_hint="Provide a relative certificate path (e.g. 'client.crt').",
                    retryable=False,
                )
            )
        ts = (now_utc or _utc_now()).astimezone(UTC)
        return Result.ok(
            cls(
                id=generate_id(IdPrefix.CONNECTION),
                slug=clean_slug,
                name=clean_name,
                category=category,
                vendor=clean_vendor,
                protocol=protocol,
                endpoint_url=clean_url,
                auth_type=auth_type,
                secret_ref=clean_secret_ref,
                mtls_cert_path=clean_mtls_cert_path,
                status=ConnectionStatus.ACTIVE,
                public_config_json=dict(public_config_json or {}),
                created_at_utc=ts,
                updated_at_utc=ts,
            )
        )

    def with_updates(
        self,
        *,
        name: str | None = None,
        endpoint_url: str | None = None,
        auth_type: ConnectionAuthType | None = None,
        secret_ref: str | None = None,
        mtls_cert_path: str | None = None,
        status: ConnectionStatus | None = None,
        public_config_json: JsonDict | None = None,
        now_utc: datetime | None = None,
    ) -> Result[ConnectionSpec, DomainError]:
        """Return a validated updated copy enforcing auth_type, secret_ref, and cert-path invariants."""
        next_auth = auth_type if auth_type is not None else self.auth_type
        raw_secret = secret_ref if secret_ref is not None else self.secret_ref
        secret_res = _validate_secret_ref(raw_secret, field_name="secret_ref")
        if secret_res.is_err:
            return Result.fail(secret_res.unwrap_err())
        clean_secret = secret_res.unwrap()

        raw_cert = mtls_cert_path if mtls_cert_path is not None else self.mtls_cert_path
        cert_res = _validate_relative_cert_path(raw_cert)
        if cert_res.is_err:
            return Result.fail(cert_res.unwrap_err())
        clean_cert = cert_res.unwrap()

        if next_auth in _AUTH_REQUIRING_SECRET_REF and clean_secret is None:
            return Result.fail(
                DomainError(
                    code="MISSING_SECRET_REF",
                    message=f"auth_type '{next_auth.value}' requires a non-empty secret_ref.",
                    remediation_hint="Provide a logical secret_store key in secret_ref.",
                    retryable=False,
                )
            )
        if next_auth is ConnectionAuthType.MTLS and clean_cert is None:
            return Result.fail(
                DomainError(
                    code="MISSING_MTLS_CERT_PATH",
                    message="auth_type 'MTLS' requires a non-empty relative mtls_cert_path.",
                    remediation_hint="Provide a relative certificate path (e.g. 'client.crt').",
                    retryable=False,
                )
            )
        ts = (now_utc or _utc_now()).astimezone(UTC)
        return Result.ok(
            replace(
                self,
                name=name.strip() if name is not None and name.strip() else self.name,
                endpoint_url=(
                    endpoint_url.strip()
                    if endpoint_url is not None and endpoint_url.strip()
                    else self.endpoint_url
                ),
                auth_type=next_auth,
                secret_ref=clean_secret,
                mtls_cert_path=clean_cert,
                status=status if status is not None else self.status,
                public_config_json=(
                    dict(public_config_json)
                    if public_config_json is not None
                    else self.public_config_json
                ),
                updated_at_utc=ts,
            )
        )


@dataclass(frozen=True)
class ConnectionEntityConfig:
    """Selected entity & sync policy (MANUAL | SCHEDULED | WEBHOOK) bound to a ConnectionSpec."""

    id: str
    connection_id: str
    source_entity_name: str
    canonical_entity_type: CanonicalSyncEntityType
    is_enabled: bool = True
    sync_mode: SyncMode = SyncMode.MANUAL
    schedule_interval: str | None = None
    temporal_schedule_id: str | None = None
    webhook_secret_ref: str | None = None
    schema_json: JsonDict = field(default_factory=dict)
    checkpoint_cursor: str | None = None
    total_records_synced: int = 0
    last_synced_at_utc: datetime | None = None
    updated_at_utc: datetime = field(default_factory=_utc_now)

    @classmethod
    def create(
        cls,
        *,
        connection_id: str,
        source_entity_name: str,
        canonical_entity_type: CanonicalSyncEntityType,
        is_enabled: bool = True,
        sync_mode: SyncMode = SyncMode.MANUAL,
        schedule_interval: str | None = None,
        webhook_secret_ref: str | None = None,
        schema_json: JsonDict | None = None,
        now_utc: datetime | None = None,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        clean_conn = connection_id.strip()
        clean_source = source_entity_name.strip()
        if not clean_conn or not clean_source:
            return Result.fail(
                DomainError(
                    code="INVALID_CONNECTION_ENTITY",
                    message="connection_id and source_entity_name must be non-empty.",
                    remediation_hint="Provide valid connection_id and source_entity_name.",
                    retryable=False,
                )
            )
        clean_interval = (
            schedule_interval.strip() if schedule_interval and schedule_interval.strip() else None
        )
        if sync_mode is SyncMode.SCHEDULED and clean_interval is None:
            return Result.fail(
                DomainError(
                    code="MISSING_SCHEDULE_INTERVAL",
                    message="SCHEDULED sync_mode requires a non-empty schedule_interval.",
                    remediation_hint="Provide an interval such as '15m', '1h', or '24h'.",
                    retryable=False,
                )
            )
        wh_res = _validate_secret_ref(webhook_secret_ref, field_name="webhook_secret_ref")
        if wh_res.is_err:
            return Result.fail(wh_res.unwrap_err())
        clean_webhook_secret = wh_res.unwrap()
        if sync_mode is SyncMode.WEBHOOK and clean_webhook_secret is None:
            return Result.fail(
                DomainError(
                    code="MISSING_WEBHOOK_SECRET_REF",
                    message=(
                        "WEBHOOK sync_mode requires a non-empty webhook_secret_ref for "
                        "fail-closed HMAC-SHA256 verification."
                    ),
                    remediation_hint="Provide a secret_store key name in webhook_secret_ref.",
                    retryable=False,
                )
            )
        ts = (now_utc or _utc_now()).astimezone(UTC)
        return Result.ok(
            cls(
                id=generate_id(IdPrefix.CONNECTION_ENTITY),
                connection_id=clean_conn,
                source_entity_name=clean_source,
                canonical_entity_type=canonical_entity_type,
                is_enabled=is_enabled,
                sync_mode=sync_mode,
                schedule_interval=clean_interval,
                webhook_secret_ref=clean_webhook_secret,
                schema_json=dict(schema_json or {}),
                updated_at_utc=ts,
            )
        )

    def with_policy(
        self,
        *,
        canonical_entity_type: CanonicalSyncEntityType,
        is_enabled: bool,
        sync_mode: SyncMode,
        schedule_interval: str | None,
        webhook_secret_ref: str | None,
        schema_json: JsonDict | None = None,
        now_utc: datetime | None = None,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        """Return an updated entity policy enforcing SCHEDULED and WEBHOOK fail-closed invariants."""
        clean_interval = (
            schedule_interval.strip() if schedule_interval and schedule_interval.strip() else None
        )
        if sync_mode is SyncMode.SCHEDULED and clean_interval is None:
            return Result.fail(
                DomainError(
                    code="MISSING_SCHEDULE_INTERVAL",
                    message="SCHEDULED sync_mode requires a non-empty schedule_interval.",
                    remediation_hint="Provide an interval such as '15m', '1h', or '24h'.",
                    retryable=False,
                )
            )
        wh_res = _validate_secret_ref(webhook_secret_ref, field_name="webhook_secret_ref")
        if wh_res.is_err:
            return Result.fail(wh_res.unwrap_err())
        clean_webhook_secret = wh_res.unwrap()
        if sync_mode is SyncMode.WEBHOOK and clean_webhook_secret is None:
            return Result.fail(
                DomainError(
                    code="MISSING_WEBHOOK_SECRET_REF",
                    message=(
                        "WEBHOOK sync_mode requires a non-empty webhook_secret_ref for "
                        "fail-closed HMAC-SHA256 verification."
                    ),
                    remediation_hint="Provide a secret_store key name in webhook_secret_ref.",
                    retryable=False,
                )
            )
        ts = (now_utc or _utc_now()).astimezone(UTC)
        return Result.ok(
            replace(
                self,
                canonical_entity_type=canonical_entity_type,
                is_enabled=is_enabled,
                sync_mode=sync_mode,
                schedule_interval=clean_interval,
                webhook_secret_ref=clean_webhook_secret,
                schema_json=dict(schema_json) if schema_json is not None else self.schema_json,
                updated_at_utc=ts,
            )
        )


@dataclass(frozen=True)
class SyncRun:
    """Auditable execution history record for a single Master Data Sync workflow run."""

    id: str
    connection_entity_id: str
    trigger_type: SyncTriggerType
    correlation_id: str
    status: SyncRunStatus = SyncRunStatus.QUEUED
    temporal_workflow_id: str | None = None
    records_fetched: int = 0
    records_synced: int = 0
    records_failed: int = 0
    error_detail: str | None = None
    started_at_utc: datetime = field(default_factory=_utc_now)
    completed_at_utc: datetime | None = None

    @classmethod
    def queued(
        cls,
        *,
        connection_entity_id: str,
        trigger_type: SyncTriggerType,
        correlation_id: str,
        temporal_workflow_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> SyncRun:
        ts = (now_utc or _utc_now()).astimezone(UTC)
        return cls(
            id=generate_id(IdPrefix.SYNC_RUN),
            connection_entity_id=connection_entity_id.strip(),
            trigger_type=trigger_type,
            correlation_id=correlation_id.strip(),
            status=SyncRunStatus.QUEUED,
            temporal_workflow_id=temporal_workflow_id,
            started_at_utc=ts,
        )

    def mark_running(self, *, temporal_workflow_id: str | None = None) -> SyncRun:
        return replace(
            self,
            status=SyncRunStatus.RUNNING,
            temporal_workflow_id=temporal_workflow_id or self.temporal_workflow_id,
            completed_at_utc=None,
        )

    def mark_completed(
        self,
        *,
        records_fetched: int,
        records_synced: int,
        records_failed: int = 0,
        completed_at_utc: datetime | None = None,
    ) -> SyncRun:
        ts = (completed_at_utc or _utc_now()).astimezone(UTC)
        return replace(
            self,
            status=SyncRunStatus.COMPLETED,
            records_fetched=max(0, records_fetched),
            records_synced=max(0, records_synced),
            records_failed=max(0, records_failed),
            error_detail=None,
            completed_at_utc=ts,
        )

    def mark_failed(
        self,
        *,
        error_detail: str,
        records_fetched: int = 0,
        records_synced: int = 0,
        records_failed: int = 0,
        completed_at_utc: datetime | None = None,
    ) -> SyncRun:
        ts = (completed_at_utc or _utc_now()).astimezone(UTC)
        return replace(
            self,
            status=SyncRunStatus.FAILED,
            records_fetched=max(0, records_fetched),
            records_synced=max(0, records_synced),
            records_failed=max(0, records_failed),
            error_detail=error_detail.strip() or "Sync run failed",
            completed_at_utc=ts,
        )
