"""Entity discovery & master-data batch extraction port + generic REST connector."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Protocol
from urllib.parse import urlsplit

import structlog

from canonical import (
    CanonicalSyncEntityType,
    ConnectionAuthType,
    DomainError,
    JsonDict,
    Result,
)
from connectors.ports import HttpClientPort
from secret_store import SecretProviderPort

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class DiscoveredEntityField:
    """Single field schema reported by an external system during entity discovery."""

    name: str
    field_type: str
    nullable: bool = True


@dataclass(frozen=True)
class DiscoveredEntitySchema:
    """Entity metadata discovered from a utility endpoint (HES / MDM / ERP / OMS / REST)."""

    name: str
    canonical_entity_type: CanonicalSyncEntityType
    primary_key: str
    description: str = ""
    fields: tuple[DiscoveredEntityField, ...] = field(default_factory=tuple)

    def to_schema_json(self) -> JsonDict:
        """Serialize discovered entity metadata into a JSON-safe dict for persistence."""
        return {
            "primary_key": self.primary_key,
            "description": self.description,
            "fields": [
                {
                    "name": item.name,
                    "type": item.field_type,
                    "nullable": item.nullable,
                }
                for item in self.fields
            ],
        }


@dataclass(frozen=True)
class EntityBatchPage:
    """Paginated batch of raw master-data records returned by an external endpoint."""

    entity_name: str
    records: tuple[JsonDict, ...]
    next_cursor: str | None = None
    has_more: bool = False


def resolve_connection_auth_headers(
    *,
    auth_type: ConnectionAuthType,
    secret_ref: str | None,
    secret_provider: SecretProviderPort | None,
) -> Result[dict[str, str], DomainError]:
    """Resolve outbound HTTP authentication headers from ``auth_type`` and ``secret_ref``.

    Never returns plaintext secrets in error messages; fails closed when a required secret_ref
    cannot be loaded from ``SecretProviderPort``.
    """
    if auth_type in (ConnectionAuthType.NONE, ConnectionAuthType.MTLS):
        return Result.ok({})
    if not secret_ref or not secret_ref.strip():
        return Result.fail(
            DomainError(
                code="MISSING_SECRET_REF",
                message=f"Connection auth_type '{auth_type.value}' requires a secret_ref.",
                remediation_hint="Configure secret_ref on the connection before probing or syncing.",
                retryable=False,
            )
        )
    if secret_provider is None:
        return Result.fail(
            DomainError(
                code="SECRET_STORE_UNAVAILABLE",
                message=(
                    f"SecretProviderPort is not configured to resolve secret_ref '{secret_ref}'."
                ),
                remediation_hint="Mount INTEGRENA_SECRETS_DIR so secret_ref values can be resolved.",
                retryable=True,
            )
        )
    sec_res = secret_provider.get_secret(secret_ref.strip())
    if sec_res.is_err:
        return Result.fail(
            DomainError(
                code="CONNECTION_SECRET_MISSING",
                message=f"Unable to load connection secret_ref '{secret_ref.strip()}'.",
                remediation_hint="Provision the referenced secret in mounted secret_store.",
                retryable=False,
            )
        )
    secret_val = sec_res.unwrap().strip()
    if auth_type is ConnectionAuthType.API_KEY:
        return Result.ok({"X-API-Key": secret_val})
    if auth_type is ConnectionAuthType.OAUTH2_CC:
        return Result.ok({"Authorization": f"Bearer {secret_val}"})
    if auth_type is ConnectionAuthType.HMAC:
        return Result.ok({"X-Integrena-Auth-Key": secret_val})
    return Result.ok({})


class EntityDiscoveryPort(Protocol):
    """Hexagonal port for testing utility connections, discovering schemas, and fetching pages."""

    async def test_connection(
        self,
        endpoint_url: str,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> Result[str, DomainError]: ...

    async def discover_entities(
        self,
        endpoint_url: str,
        *,
        vendor: str,
        headers: Mapping[str, str] | None = None,
    ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]: ...

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]: ...


def _default_vendor_catalog(vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
    """Vendor-native fallback schema catalog for SOAP/legacy utility endpoints without REST discovery."""
    norm = vendor.strip().lower()
    meter_schema = DiscoveredEntitySchema(
        name="MeterAssets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        primary_key="meter_serial",
        description="Utility smart meter fleet registry with HES routing & OBIS multiplier metadata.",
        fields=(
            DiscoveredEntityField("meter_serial", "string", False),
            DiscoveredEntityField("service_point_id", "string", False),
            DiscoveredEntityField("hes_vendor", "string", False),
            DiscoveredEntityField("hes_endpoint_key", "string", False),
            DiscoveredEntityField("meter_timezone", "string", False),
            DiscoveredEntityField("ct_pt_multiplier", "number", False),
            DiscoveredEntityField("feeder_id", "string", True),
            DiscoveredEntityField("transformer_id", "string", True),
        ),
    )
    service_order_schema = DiscoveredEntitySchema(
        name="ServiceOrders",
        canonical_entity_type=CanonicalSyncEntityType.SERVICE_ORDER,
        primary_key="external_order_id",
        description="CIS/ERP connect, disconnect, and meter-exchange service orders.",
        fields=(
            DiscoveredEntityField("external_order_id", "string", False),
            DiscoveredEntityField("service_point_id", "string", False),
            DiscoveredEntityField("order_type", "string", False),
            DiscoveredEntityField("status", "string", False),
            DiscoveredEntityField("meter_serial", "string", True),
            DiscoveredEntityField("premise_id", "string", True),
        ),
    )
    work_order_schema = DiscoveredEntitySchema(
        name="WorkOrders",
        canonical_entity_type=CanonicalSyncEntityType.WORK_ORDER,
        primary_key="external_work_order_id",
        description="Field crew inspection, repair, and replacement work orders.",
        fields=(
            DiscoveredEntityField("external_work_order_id", "string", False),
            DiscoveredEntityField("service_point_id", "string", False),
            DiscoveredEntityField("work_type", "string", False),
            DiscoveredEntityField("status", "string", False),
            DiscoveredEntityField("priority", "integer", False),
            DiscoveredEntityField("meter_serial", "string", True),
            DiscoveredEntityField("assigned_crew", "string", True),
        ),
    )
    readings_schema = DiscoveredEntitySchema(
        name="IntervalReadings",
        canonical_entity_type=CanonicalSyncEntityType.INTERVAL_READINGS,
        primary_key="meter_serial",
        description="Interval AMI meter reading stream (15-min / hourly OBIS register intervals).",
        fields=(
            DiscoveredEntityField("meter_serial", "string", False),
            DiscoveredEntityField("interval_start_utc", "datetime", False),
            DiscoveredEntityField("value", "number", False),
            DiscoveredEntityField("obis_code", "string", False),
            DiscoveredEntityField("quality_flag", "string", False),
        ),
    )
    if norm in ("sap_isu", "sap", "erp"):
        return (meter_schema, service_order_schema, work_order_schema)
    if norm in ("oracle_mdm", "itron_ee", "mdm"):
        return (meter_schema, readings_schema)
    if norm in ("oms", "utility_oms"):
        return (work_order_schema, service_order_schema)
    return (meter_schema, readings_schema)


def _health_probe_url(endpoint_url: str) -> str:
    stripped = endpoint_url.strip().rstrip("/")
    parsed = urlsplit(stripped)
    if not parsed.path or parsed.path == "/":
        return f"{stripped}/health"
    return f"{parsed.scheme}://{parsed.netloc}/health"


def _parse_canonical_entity_type(raw: object) -> CanonicalSyncEntityType:
    if isinstance(raw, str):
        candidate = raw.strip().upper()
        for member in CanonicalSyncEntityType:
            if member.value == candidate:
                return member
    return CanonicalSyncEntityType.METER_ASSET


def _parse_discovered_entities(raw_payload: object) -> tuple[DiscoveredEntitySchema, ...] | None:
    if not isinstance(raw_payload, dict):
        return None
    raw_entities = raw_payload.get("entities")
    if not isinstance(raw_entities, list):
        return None
    parsed: list[DiscoveredEntitySchema] = []
    for item in raw_entities:
        if not isinstance(item, dict):
            continue
        name_val = item.get("name")
        if not isinstance(name_val, str) or not name_val.strip():
            continue
        pk_val = item.get("primary_key")
        desc_val = item.get("description")
        raw_fields = item.get("fields")
        fields_list: list[DiscoveredEntityField] = []
        if isinstance(raw_fields, list):
            for field_item in raw_fields:
                if not isinstance(field_item, dict):
                    continue
                f_name = field_item.get("name")
                f_type = field_item.get("type")
                f_nullable = field_item.get("nullable")
                if isinstance(f_name, str) and f_name.strip():
                    fields_list.append(
                        DiscoveredEntityField(
                            name=f_name.strip(),
                            field_type=f_type.strip()
                            if isinstance(f_type, str) and f_type.strip()
                            else "string",
                            nullable=bool(f_nullable) if isinstance(f_nullable, bool) else True,
                        )
                    )
        parsed.append(
            DiscoveredEntitySchema(
                name=name_val.strip(),
                canonical_entity_type=_parse_canonical_entity_type(
                    item.get("canonical_entity_type")
                ),
                primary_key=pk_val.strip() if isinstance(pk_val, str) and pk_val.strip() else "id",
                description=desc_val.strip() if isinstance(desc_val, str) else "",
                fields=tuple(fields_list),
            )
        )
    return tuple(parsed)


class GenericRestDiscoveryConnector:
    """HTTP-backed discovery & master-data extraction connector implementing ``EntityDiscoveryPort``."""

    def __init__(self, http_client: HttpClientPort) -> None:
        self._http = http_client

    async def test_connection(
        self,
        endpoint_url: str,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> Result[str, DomainError]:
        base = endpoint_url.strip().rstrip("/")
        probe_candidates = (f"{base}/health", _health_probe_url(base), base)
        seen: set[str] = set()
        last_error: DomainError | None = None
        for url in probe_candidates:
            if url in seen:
                continue
            seen.add(url)
            res = await self._http.request("GET", url, headers=headers)
            if res.is_err:
                last_error = res.unwrap_err()
                continue
            snap = res.unwrap()
            if 200 <= snap.status_code < 300:
                return Result.ok(f"HTTP {snap.status_code} OK ({url})")
            if snap.status_code in (401, 403):
                return Result.fail(
                    DomainError(
                        code="CONNECTION_AUTH_FAILED",
                        message=f"Endpoint '{url}' rejected credentials with HTTP {snap.status_code}.",
                        remediation_hint="Verify the configured secret_ref or mTLS certificate bundle.",
                        retryable=False,
                    )
                )
            last_error = DomainError(
                code="CONNECTION_PROBE_FAILED",
                message=f"Endpoint '{url}' returned HTTP {snap.status_code}.",
                remediation_hint="Check endpoint reachability and vendor API path.",
                retryable=snap.status_code >= 500,
            )
        if last_error is not None:
            return Result.fail(last_error)
        return Result.fail(
            DomainError(
                code="CONNECTION_PROBE_FAILED",
                message=f"Unable to probe endpoint '{endpoint_url}'.",
                remediation_hint="Verify endpoint URL and network connectivity.",
                retryable=True,
            )
        )

    async def discover_entities(
        self,
        endpoint_url: str,
        *,
        vendor: str,
        headers: Mapping[str, str] | None = None,
    ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
        base = endpoint_url.strip().rstrip("/")
        discovery_url = f"{base}/discovery/entities"
        res = await self._http.request("GET", discovery_url, headers=headers)
        if res.is_ok:
            snap = res.unwrap()
            if 200 <= snap.status_code < 300:
                try:
                    decoded = json.loads(snap.text)
                except ValueError:
                    decoded = None
                parsed = _parse_discovered_entities(decoded)
                if parsed is not None:
                    return Result.ok(parsed)
            if snap.status_code in (401, 403):
                return Result.fail(
                    DomainError(
                        code="DISCOVERY_AUTH_FAILED",
                        message=(
                            f"Entity discovery at '{discovery_url}' failed with HTTP "
                            f"{snap.status_code}."
                        ),
                        remediation_hint="Verify connection authentication credentials.",
                        retryable=False,
                    )
                )
            if snap.status_code in (404, 405, 501):
                logger.info(
                    "entity_discovery_using_vendor_catalog_fallback",
                    vendor=vendor,
                    discovery_url=discovery_url,
                    status_code=snap.status_code,
                )
                return Result.ok(_default_vendor_catalog(vendor))
            return Result.fail(
                DomainError(
                    code="DISCOVERY_HTTP_ERROR",
                    message=f"Entity discovery returned HTTP {snap.status_code} from '{discovery_url}'.",
                    remediation_hint="Verify the remote endpoint supports /discovery/entities.",
                    retryable=snap.status_code >= 500,
                )
            )
        return Result.fail(res.unwrap_err())

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]:
        base = endpoint_url.strip().rstrip("/")
        clean_entity = entity_name.strip()
        url = f"{base}/discovery/entities/{clean_entity}"
        params: dict[str, str] | None = {"cursor": cursor} if cursor else None
        res = await self._http.request("GET", url, headers=headers, params=params)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        snap = res.unwrap()
        if snap.status_code < 200 or snap.status_code >= 300:
            return Result.fail(
                DomainError(
                    code="ENTITY_FETCH_HTTP_ERROR",
                    message=f"Fetching entity '{clean_entity}' from '{url}' failed with HTTP {snap.status_code}.",
                    remediation_hint="Verify endpoint availability and entity name.",
                    retryable=snap.status_code >= 500 or snap.status_code == 429,
                )
            )
        try:
            decoded = json.loads(snap.text)
        except ValueError as exc:
            return Result.fail(
                DomainError(
                    code="ENTITY_FETCH_INVALID_JSON",
                    message=f"Entity '{clean_entity}' response was not valid JSON: {exc}",
                    remediation_hint="Ensure the external endpoint returns a JSON object with a 'records' array.",
                    retryable=False,
                )
            )
        if not isinstance(decoded, dict):
            return Result.fail(
                DomainError(
                    code="ENTITY_FETCH_INVALID_PAYLOAD",
                    message=f"Entity '{clean_entity}' response must be a JSON object.",
                    remediation_hint="Return {'records': [...], 'next_cursor': '...'} from the endpoint.",
                    retryable=False,
                )
            )
        raw_records = decoded.get("records")
        if not isinstance(raw_records, list):
            return Result.fail(
                DomainError(
                    code="ENTITY_FETCH_MISSING_RECORDS",
                    message=f"Entity '{clean_entity}' response is missing a 'records' list.",
                    remediation_hint="Return a JSON list under the 'records' field.",
                    retryable=False,
                )
            )
        records: list[JsonDict] = [rec for rec in raw_records if isinstance(rec, dict)]
        next_cursor_raw = decoded.get("next_cursor")
        next_cursor = (
            next_cursor_raw.strip()
            if isinstance(next_cursor_raw, str) and next_cursor_raw.strip()
            else None
        )
        has_more_raw = decoded.get("has_more")
        has_more = (
            has_more_raw
            if isinstance(has_more_raw, bool)
            else (next_cursor is not None and next_cursor != cursor and len(records) > 0)
        )
        return Result.ok(
            EntityBatchPage(
                entity_name=clean_entity,
                records=tuple(records),
                next_cursor=next_cursor,
                has_more=has_more,
            )
        )


__all__ = [
    "DiscoveredEntityField",
    "DiscoveredEntitySchema",
    "EntityBatchPage",
    "EntityDiscoveryPort",
    "GenericRestDiscoveryConnector",
    "resolve_connection_auth_headers",
]
