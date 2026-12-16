"""Pure domain models for self-service utility Connections, Sync Entities, and Sync Runs."""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from urllib.parse import urlsplit

from canonical.enums import (
    CanonicalSyncEntityType,
    ConnectionAuthType,
    ConnectionCategory,
    ConnectionProtocol,
    ConnectionStatus,
    ConnectionTestStatus,
    SyncFromWindow,
    SyncMode,
    SyncRunStatus,
    SyncStrategy,
    SyncTriggerType,
)
from canonical.ids import IdPrefix
from canonical.models._timestamps import normalize_optional_utc
from seedwork import DomainError, JsonDict, Result, ValidationError, generate_id

_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,62}$")
_SAFE_SECRET_REF_RE = re.compile(r"^[A-Za-z0-9._:/-]{1,256}$")
_KAFKA_HOST_PORT_RE = re.compile(r"^[A-Za-z0-9._-]+:[0-9]{1,5}$")
_SFTP_HOST_RE = re.compile(r"^(?:sftp://)?[A-Za-z0-9._-]+(?::[0-9]{1,5})?(?:/[A-Za-z0-9._/-]*)?$")
_AUTH_REQUIRING_SECRET_REF: frozenset[ConnectionAuthType] = frozenset(
    {
        ConnectionAuthType.BASIC,
        ConnectionAuthType.BEARER_TOKEN,
        ConnectionAuthType.API_KEY,
        ConnectionAuthType.OAUTH2_CC,
        ConnectionAuthType.HMAC,
        ConnectionAuthType.SASL_PLAINTEXT,
        ConnectionAuthType.SASL_SSL,
    }
)


_MAX_KAFKA_BROKERS = 10


class ConnectionUnsetType:
    """Sentinel distinguishing omitted optional fields from explicit None."""


CONNECTION_UNSET = ConnectionUnsetType()


def validate_connection_endpoint_format(
    protocol: ConnectionProtocol,
    endpoint_url: str,
) -> Result[str, DomainError]:
    """Validate endpoint address syntax per wire protocol (REST/SOAP/WEBHOOK, KAFKA, SFTP)."""
    clean = endpoint_url.strip()
    if not clean or any(ch.isspace() for ch in clean):
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message="Connection endpoint_url must be non-empty and free of whitespace.",
                remediation_hint="Provide a valid endpoint address for the selected protocol.",
            )
        )
    if protocol is ConnectionProtocol.KAFKA:
        raw_parts = clean.split(",")
        if any(not part.strip() for part in raw_parts):
            return Result.fail(
                ValidationError(
                    code="INVALID_KAFKA_BOOTSTRAP_SERVERS",
                    message="Kafka endpoint_url must not contain empty broker segments.",
                    remediation_hint="Provide comma-separated brokers (e.g. 'redpanda:9092,redpanda-2:9092').",
                )
            )
        brokers = [part.strip() for part in raw_parts]
        if len(brokers) > _MAX_KAFKA_BROKERS:
            return Result.fail(
                ValidationError(
                    code="TOO_MANY_KAFKA_BROKERS",
                    message=f"Kafka endpoint_url exceeds maximum of {_MAX_KAFKA_BROKERS} brokers.",
                    remediation_hint="Provide a bootstrap list of at most 10 Kafka broker endpoints.",
                )
            )
        for broker in brokers:
            if not _KAFKA_HOST_PORT_RE.match(broker):
                return Result.fail(
                    ValidationError(
                        code="INVALID_KAFKA_BOOTSTRAP_SERVERS",
                        message=f"Invalid Kafka broker address '{broker}'.",
                        remediation_hint="Use host:port format without a scheme (e.g. 'kafka.internal:9092').",
                    )
                )
            port = int(broker.rsplit(":", 1)[1])
            if port < 1 or port > 65535:
                return Result.fail(
                    ValidationError(
                        code="INVALID_KAFKA_PORT",
                        message=f"Kafka broker port must be between 1 and 65535, got {port}.",
                        remediation_hint="Specify a valid TCP port (typically 9092 or 9093).",
                    )
                )
        return Result.ok(",".join(brokers))
    if protocol is ConnectionProtocol.SFTP:
        normalized_sftp = clean if clean.lower().startswith("sftp://") else f"sftp://{clean}"
        parsed_sftp = urlsplit(normalized_sftp)
        if parsed_sftp.username is not None or parsed_sftp.password is not None:
            return Result.fail(
                ValidationError(
                    code="EMBEDDED_URL_CREDENTIALS",
                    message="SFTP endpoint_url must not contain embedded username or password credentials.",
                    remediation_hint="Store SFTP credentials in secret_store and reference them via secret_ref.",
                )
            )
        if not _SFTP_HOST_RE.match(clean) or ".." in clean:
            return Result.fail(
                ValidationError(
                    code="INVALID_SFTP_ENDPOINT",
                    message=f"Invalid SFTP endpoint '{clean}'.",
                    remediation_hint="Use 'sftp://host:22/base-dir' or 'host:22' without '..'.",
                )
            )
        if not parsed_sftp.hostname:
            return Result.fail(
                ValidationError(
                    code="INVALID_SFTP_ENDPOINT",
                    message=f"SFTP endpoint '{clean}' must include a non-empty hostname.",
                    remediation_hint="Use 'sftp://host:22/base-dir' or 'host:22'.",
                )
            )
        try:
            sftp_port = parsed_sftp.port
        except ValueError:
            return Result.fail(
                ValidationError(
                    code="INVALID_SFTP_PORT",
                    message=f"SFTP endpoint '{clean}' has an out-of-range TCP port (must be 1..65535).",
                    remediation_hint="Specify a valid TCP port (typically 22).",
                )
            )
        if sftp_port is not None and (sftp_port < 1 or sftp_port > 65535):
            return Result.fail(
                ValidationError(
                    code="INVALID_SFTP_PORT",
                    message=f"SFTP port must be between 1 and 65535, got {sftp_port}.",
                    remediation_hint="Specify a valid TCP port (typically 22).",
                )
            )
        if parsed_sftp.username is not None or parsed_sftp.password is not None:
            return Result.fail(
                ValidationError(
                    code="EMBEDDED_URL_CREDENTIALS",
                    message="SFTP endpoint_url must not contain embedded username or password credentials.",
                    remediation_hint="Store SFTP credentials in secret_store and reference them via secret_ref.",
                )
            )
        return Result.ok(clean)
    parsed_http = urlsplit(clean)
    if parsed_http.scheme.lower() not in ("https", "http"):
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message=f"{protocol.value} endpoint_url must start with 'https://' or 'http://'.",
                remediation_hint="Provide a full HTTP or HTTPS endpoint URL.",
            )
        )
    if parsed_http.username is not None or parsed_http.password is not None:
        return Result.fail(
            ValidationError(
                code="EMBEDDED_URL_CREDENTIALS",
                message=f"{protocol.value} endpoint_url must not contain embedded username or password credentials.",
                remediation_hint="Store credentials in secret_store and reference them via secret_ref.",
            )
        )
    if not parsed_http.hostname:
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message=f"{protocol.value} endpoint_url '{clean}' must include a non-empty hostname.",
                remediation_hint="Provide a full HTTP or HTTPS URL with a valid host.",
            )
        )
    try:
        http_port = parsed_http.port
    except ValueError:
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message=f"{protocol.value} endpoint_url '{clean}' has an invalid TCP port.",
                remediation_hint="Specify a valid TCP port between 1 and 65535.",
            )
        )
    if http_port is not None and (http_port < 1 or http_port > 65535):
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message=f"{protocol.value} endpoint_url port must be between 1 and 65535.",
                remediation_hint="Specify a valid TCP port between 1 and 65535.",
            )
        )
    return Result.ok(clean)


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
            ValidationError(
                code="INVALID_MTLS_CERT_PATH",
                message=(
                    f"mTLS certificate path '{cleaned}' must be a clean relative path "
                    "without '..' or leading '/'."
                ),
                remediation_hint="Provide a relative path inside the mounted mTLS directory (e.g. 'client.crt' or 'hes/client.crt').",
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
            ValidationError(
                code="INVALID_SECRET_REF",
                message=f"{field_name} must be a logical key reference, never a raw secret or whitespace.",
                remediation_hint="Reference a key stored in secret_store (e.g. 'sap_isu_oauth').",
            )
        )
    return Result.ok(cleaned)


_SOURCE_ENTITY_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def _require_aware_utc(dt: datetime | None, *, field_name: str) -> datetime:
    if dt is None:
        return _utc_now()
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{field_name} must be a timezone-aware UTC datetime.")
    return dt.astimezone(UTC)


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
                ValidationError(
                    code="INVALID_CONNECTION_SLUG",
                    message=(
                        f"Connection slug '{slug}' must be 2-63 lowercase alphanumeric characters, "
                        "hyphens, or underscores."
                    ),
                    remediation_hint="Use a slug like 'sap-isu-prod' or 'landis-west-01'.",
                )
            )
        clean_name = name.strip()
        clean_vendor = vendor.strip().lower()
        clean_url = endpoint_url.strip()
        if not clean_name or not clean_vendor or not clean_url:
            return Result.fail(
                ValidationError(
                    code="INVALID_CONNECTION",
                    message="Connection name, vendor, and endpoint_url must be non-empty.",
                    remediation_hint="Provide non-blank connection details.",
                )
            )
        ep_res = validate_connection_endpoint_format(protocol, clean_url)
        if ep_res.is_err:
            return Result.fail(ep_res.unwrap_err())
        clean_url = ep_res.unwrap()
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
                ValidationError(
                    code="MISSING_SECRET_REF",
                    message=f"auth_type '{auth_type.value}' requires a non-empty secret_ref.",
                    remediation_hint="Provide a logical secret_store key in secret_ref.",
                )
            )
        if auth_type is ConnectionAuthType.MTLS and clean_mtls_cert_path is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_MTLS_CERT_PATH",
                    message="auth_type 'MTLS' requires a non-empty relative mtls_cert_path.",
                    remediation_hint="Provide a relative certificate path (e.g. 'client.crt').",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap() or _utc_now()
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
        secret_ref: str | ConnectionUnsetType | None = CONNECTION_UNSET,
        mtls_cert_path: str | ConnectionUnsetType | None = CONNECTION_UNSET,
        status: ConnectionStatus | None = None,
        public_config_json: JsonDict | None = None,
        now_utc: datetime | None = None,
    ) -> Result[ConnectionSpec, DomainError]:
        """Return a validated updated copy enforcing auth_type, secret_ref, and cert-path invariants."""
        next_auth = auth_type if auth_type is not None else self.auth_type
        if isinstance(secret_ref, ConnectionUnsetType):
            raw_secret = self.secret_ref if next_auth in _AUTH_REQUIRING_SECRET_REF else None
        else:
            raw_secret = secret_ref
        secret_res = _validate_secret_ref(raw_secret, field_name="secret_ref")
        if secret_res.is_err:
            return Result.fail(secret_res.unwrap_err())
        clean_secret = secret_res.unwrap() if next_auth in _AUTH_REQUIRING_SECRET_REF else None

        if isinstance(mtls_cert_path, ConnectionUnsetType):
            raw_cert = self.mtls_cert_path if next_auth is ConnectionAuthType.MTLS else None
        else:
            raw_cert = mtls_cert_path
        cert_res = _validate_relative_cert_path(raw_cert)
        if cert_res.is_err:
            return Result.fail(cert_res.unwrap_err())
        clean_cert = cert_res.unwrap() if next_auth is ConnectionAuthType.MTLS else None

        if next_auth in _AUTH_REQUIRING_SECRET_REF and clean_secret is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_SECRET_REF",
                    message=f"auth_type '{next_auth.value}' requires a non-empty secret_ref.",
                    remediation_hint="Provide a logical secret_store key in secret_ref.",
                )
            )
        if next_auth is ConnectionAuthType.MTLS and clean_cert is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_MTLS_CERT_PATH",
                    message="auth_type 'MTLS' requires a non-empty relative mtls_cert_path.",
                    remediation_hint="Provide a relative certificate path (e.g. 'client.crt').",
                )
            )
        next_name = self.name
        if name is not None:
            next_name = name.strip()
            if not next_name:
                return Result.fail(
                    ValidationError(
                        code="INVALID_CONNECTION",
                        message="Connection name must be non-empty.",
                        remediation_hint="Provide a non-blank connection name.",
                    )
                )
        next_url = self.endpoint_url
        if endpoint_url is not None:
            if not endpoint_url.strip():
                return Result.fail(
                    ValidationError(
                        code="INVALID_CONNECTION",
                        message="Connection endpoint_url must be non-empty.",
                        remediation_hint="Provide a non-blank endpoint_url.",
                    )
                )
            ep_res = validate_connection_endpoint_format(self.protocol, endpoint_url)
            if ep_res.is_err:
                return Result.fail(ep_res.unwrap_err())
            next_url = ep_res.unwrap()
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap() or _utc_now()
        return Result.ok(
            replace(
                self,
                name=next_name,
                endpoint_url=next_url,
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
    """Selected entity & sync policy bound to a ConnectionSpec."""

    id: str
    connection_id: str
    source_entity_name: str
    canonical_entity_type: CanonicalSyncEntityType
    is_enabled: bool = True
    sync_mode: SyncMode = SyncMode.MANUAL
    sync_strategy: SyncStrategy = SyncStrategy.INCREMENTAL
    sync_from: SyncFromWindow = SyncFromWindow.ALL
    sync_from_at_utc: datetime | None = None
    schedule_interval: str | None = None
    temporal_schedule_id: str | None = None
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
        sync_strategy: SyncStrategy = SyncStrategy.INCREMENTAL,
        sync_from: SyncFromWindow = SyncFromWindow.ALL,
        sync_from_at_utc: datetime | None = None,
        schedule_interval: str | None = None,
        schema_json: JsonDict | None = None,
        now_utc: datetime | None = None,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        clean_conn = connection_id.strip()
        clean_source = source_entity_name.strip()
        if not clean_conn or not clean_source:
            return Result.fail(
                ValidationError(
                    code="INVALID_CONNECTION_ENTITY",
                    message="connection_id and source_entity_name must be non-empty.",
                    remediation_hint="Provide valid connection_id and source_entity_name.",
                )
            )
        if not _SOURCE_ENTITY_NAME_RE.match(clean_source) or ".." in clean_source:
            return Result.fail(
                ValidationError(
                    code="INVALID_SOURCE_ENTITY_NAME",
                    message=(
                        f"source_entity_name '{clean_source}' contains invalid URI path characters."
                    ),
                    remediation_hint=(
                        "Use a single safe identifier (alphanumeric, '.', '_', '-', ':') "
                        "without path separators, query strings, or '..'."
                    ),
                )
            )
        clean_interval = (
            schedule_interval.strip() if schedule_interval and schedule_interval.strip() else None
        )
        if sync_mode is SyncMode.SCHEDULED and clean_interval is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_SCHEDULE_INTERVAL",
                    message="SCHEDULED sync_mode requires a non-empty schedule_interval.",
                    remediation_hint="Provide an interval such as '15m', '1h', or '24h'.",
                )
            )
        normalized_from_at: datetime | None = None
        if sync_from is SyncFromWindow.CUSTOM:
            if sync_from_at_utc is None:
                return Result.fail(
                    ValidationError(
                        code="MISSING_SYNC_FROM_DATE",
                        message="CUSTOM sync_from window requires sync_from_at_utc.",
                        remediation_hint="Provide an explicit UTC start timestamp for CUSTOM sync_from.",
                    )
                )
            if sync_from_at_utc.tzinfo is None or sync_from_at_utc.utcoffset() is None:
                return Result.fail(
                    ValidationError(
                        code="NAIVE_TIMESTAMP",
                        message="sync_from_at_utc must be timezone-aware UTC.",
                        remediation_hint="Provide a timezone-aware UTC timestamp.",
                    )
                )
            normalized_from_at = sync_from_at_utc.astimezone(UTC)
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap()
        return Result.ok(
            cls(
                id=generate_id(IdPrefix.CONNECTION_ENTITY),
                connection_id=clean_conn,
                source_entity_name=clean_source,
                canonical_entity_type=canonical_entity_type,
                is_enabled=is_enabled,
                sync_mode=sync_mode,
                sync_strategy=sync_strategy,
                sync_from=sync_from,
                sync_from_at_utc=normalized_from_at,
                schedule_interval=clean_interval,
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
        sync_strategy: SyncStrategy | None = None,
        sync_from: SyncFromWindow | None = None,
        sync_from_at_utc: datetime | None = None,
        schema_json: JsonDict | None = None,
        now_utc: datetime | None = None,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        """Return an updated entity policy enforcing SCHEDULED and CUSTOM window invariants."""
        clean_interval = (
            schedule_interval.strip() if schedule_interval and schedule_interval.strip() else None
        )
        if sync_mode is SyncMode.SCHEDULED and clean_interval is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_SCHEDULE_INTERVAL",
                    message="SCHEDULED sync_mode requires a non-empty schedule_interval.",
                    remediation_hint="Provide an interval such as '15m', '1h', or '24h'.",
                )
            )
        next_strategy = sync_strategy if sync_strategy is not None else self.sync_strategy
        next_from = sync_from if sync_from is not None else self.sync_from
        normalized_from_at: datetime | None = None
        if next_from is SyncFromWindow.CUSTOM:
            candidate_from_at = (
                sync_from_at_utc if sync_from_at_utc is not None else self.sync_from_at_utc
            )
            if candidate_from_at is None:
                return Result.fail(
                    ValidationError(
                        code="MISSING_SYNC_FROM_DATE",
                        message="CUSTOM sync_from window requires sync_from_at_utc.",
                        remediation_hint="Provide an explicit UTC start timestamp for CUSTOM sync_from.",
                    )
                )
            if candidate_from_at.tzinfo is None or candidate_from_at.utcoffset() is None:
                return Result.fail(
                    ValidationError(
                        code="NAIVE_TIMESTAMP",
                        message="sync_from_at_utc must be timezone-aware UTC.",
                        remediation_hint="Provide a timezone-aware UTC timestamp.",
                    )
                )
            normalized_from_at = candidate_from_at.astimezone(UTC)
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap()
        return Result.ok(
            replace(
                self,
                canonical_entity_type=canonical_entity_type,
                is_enabled=is_enabled,
                sync_mode=sync_mode,
                sync_strategy=next_strategy,
                sync_from=next_from,
                sync_from_at_utc=normalized_from_at,
                schedule_interval=clean_interval,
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
    sync_strategy: SyncStrategy = SyncStrategy.INCREMENTAL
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
        sync_strategy: SyncStrategy = SyncStrategy.INCREMENTAL,
        temporal_workflow_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> SyncRun:
        ts = _require_aware_utc(now_utc, field_name="now_utc")
        return cls(
            id=generate_id(IdPrefix.SYNC_RUN),
            connection_entity_id=connection_entity_id.strip(),
            trigger_type=trigger_type,
            correlation_id=correlation_id.strip(),
            status=SyncRunStatus.QUEUED,
            sync_strategy=sync_strategy,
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
        ts = _require_aware_utc(completed_at_utc, field_name="completed_at_utc")
        return replace(
            self,
            status=SyncRunStatus.COMPLETED,
            records_fetched=max(0, records_fetched),
            records_synced=max(0, records_synced),
            records_failed=max(0, records_failed),
            error_detail=None,
            completed_at_utc=ts,
        )

    def mark_partial(
        self,
        *,
        error_detail: str,
        records_fetched: int,
        records_synced: int,
        records_failed: int,
        completed_at_utc: datetime | None = None,
    ) -> SyncRun:
        ts = _require_aware_utc(completed_at_utc, field_name="completed_at_utc")
        return replace(
            self,
            status=SyncRunStatus.PARTIAL,
            records_fetched=max(0, records_fetched),
            records_synced=max(0, records_synced),
            records_failed=max(1, records_failed),
            error_detail=error_detail.strip() or "Sync run partially completed with failures",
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
        ts = _require_aware_utc(completed_at_utc, field_name="completed_at_utc")
        return replace(
            self,
            status=SyncRunStatus.FAILED,
            records_fetched=max(0, records_fetched),
            records_synced=max(0, records_synced),
            records_failed=max(0, records_failed),
            error_detail=error_detail.strip() or "Sync run failed",
            completed_at_utc=ts,
        )

    def mark_canceled(
        self,
        *,
        reason: str = "Stopped by operator",
        completed_at_utc: datetime | None = None,
    ) -> SyncRun:
        ts = _require_aware_utc(completed_at_utc, field_name="completed_at_utc")
        return replace(
            self,
            status=SyncRunStatus.CANCELED,
            error_detail=reason.strip() or "Stopped by operator",
            completed_at_utc=ts,
        )
