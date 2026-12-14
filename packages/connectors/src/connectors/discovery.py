"""Entity discovery & connection entity batch extraction port + generic REST connector."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Protocol
from urllib.parse import quote, urlsplit

import structlog

from canonical import (
    CanonicalSyncEntityType,
    ConnectionAuthType,
)
from connectors.ports import HttpClientPort
from connectors.transports import (
    DistributedOAuth2Config,
    DistributedOAuth2TokenManager,
    HttpAuthExpiredError,
    HttpAuthForbiddenError,
    InvalidResponsePayloadError,
    build_http_domain_error,
    parse_oauth2_secret_config,
)
from secret_store import SecretProviderPort
from security import sanitize_url_for_logging
from seedwork import (
    DomainError,
    InternalError,
    JsonDict,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)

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
    canonical_entity_type: CanonicalSyncEntityType | None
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
                    "field_type": item.field_type,
                    "nullable": item.nullable,
                }
                for item in self.fields
            ],
        }


@dataclass(frozen=True)
class EntityBatchPage:
    """Paginated batch of raw entity records returned by an external endpoint."""

    entity_name: str
    records: tuple[JsonDict, ...]
    next_cursor: str | None = None
    has_more: bool = False


@dataclass(frozen=True)
class ResolvedConnectionAuth:
    """Resolved outbound HTTP headers and optional OAuth2 rotation context for a connection."""

    headers: Mapping[str, str] = field(
        default_factory=lambda: MappingProxyType({}),
        repr=False,
    )
    oauth2_config: DistributedOAuth2Config | None = None
    access_token: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.headers, MappingProxyType):
            object.__setattr__(self, "headers", MappingProxyType(dict(self.headers)))


async def resolve_connection_auth(
    *,
    connection_id: str,
    auth_type: ConnectionAuthType,
    secret_ref: str | None,
    secret_provider: SecretProviderPort | None,
    oauth2_token_manager: DistributedOAuth2TokenManager | None = None,
) -> Result[ResolvedConnectionAuth, DomainError]:
    """Resolve outbound HTTP auth headers across API and Temporal workers (fail-closed).

    For ``OAUTH2_CC`` connections backed by JSON OAuth2 credentials, exchanges tokens via
    ``DistributedOAuth2TokenManager`` and NEVER sends raw JSON ``client_secret`` strings
    in ``Authorization: Bearer`` headers.
    """
    if auth_type in (ConnectionAuthType.NONE, ConnectionAuthType.MTLS):
        return Result.ok(ResolvedConnectionAuth())
    if not secret_ref or not secret_ref.strip():
        return Result.fail(
            ValidationError(
                code="MISSING_SECRET_REF",
                message=f"Connection auth_type '{auth_type.value}' requires a secret_ref.",
                remediation_hint="Configure secret_ref on the connection before probing or syncing.",
            )
        )
    if secret_provider is None:
        return Result.fail(
            TransientError(
                code="SECRET_STORE_UNAVAILABLE",
                message=(
                    f"SecretProviderPort is not configured to resolve secret_ref '{secret_ref}'."
                ),
                remediation_hint="Mount INTEGRENA_SECRETS_DIR so secret_ref values can be resolved.",
            )
        )
    sec_res = secret_provider.get_secret(secret_ref.strip())
    if sec_res.is_err:
        sec_err = sec_res.unwrap_err()
        if isinstance(sec_err, NotFoundError):
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_SECRET_MISSING",
                    message=f"Unable to load connection secret_ref '{secret_ref.strip()}'.",
                    remediation_hint="Provision the referenced secret in mounted secret_store.",
                )
            )
        return Result.fail(sec_err)
    secret_val = sec_res.unwrap().strip()
    if auth_type is ConnectionAuthType.API_KEY:
        return Result.ok(ResolvedConnectionAuth(headers={"X-API-Key": secret_val}))
    if auth_type is ConnectionAuthType.HMAC:
        return Result.ok(ResolvedConnectionAuth(headers={"X-Integrena-Auth-Key": secret_val}))
    if auth_type is ConnectionAuthType.OAUTH2_CC:
        cfg_res = parse_oauth2_secret_config(
            connection_id=connection_id,
            raw_secret=secret_val,
        )
        if cfg_res.is_err:
            return Result.fail(cfg_res.unwrap_err())
        oauth2_cfg = cfg_res.unwrap()
        if oauth2_cfg is not None:
            if oauth2_token_manager is None:
                return Result.fail(
                    InternalError(
                        code="OAUTH2_TOKEN_MANAGER_UNAVAILABLE",
                        message=(
                            "DistributedOAuth2TokenManager is not configured for OAuth2 "
                            f"connection '{connection_id}'."
                        ),
                        remediation_hint=(
                            "Configure INTEGRENA_TOKEN_CIPHER_KEY or oauth2_token_cipher_key "
                            "secret so API and workers can exchange OAuth2 credentials."
                        ),
                    )
                )
            tok_res = await oauth2_token_manager.get_valid_token(oauth2_cfg)
            if tok_res.is_err:
                return Result.fail(tok_res.unwrap_err())
            tok = tok_res.unwrap()
            return Result.ok(
                ResolvedConnectionAuth(
                    headers={"Authorization": f"{tok.token_type} {tok.access_token}"},
                    oauth2_config=oauth2_cfg,
                    access_token=tok.access_token,
                )
            )
        return Result.ok(ResolvedConnectionAuth(headers={"Authorization": f"Bearer {secret_val}"}))
    return Result.ok(ResolvedConnectionAuth())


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
    """Vendor-native 1-SoR fallback schema catalog for SOAP/legacy utility endpoints."""
    norm = vendor.strip().lower()
    consumer_schema = DiscoveredEntitySchema(
        name="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        primary_key="account_number",
        description="Authoritative customer and billing account master directory.",
        fields=(
            DiscoveredEntityField("account_number", "string", False),
            DiscoveredEntityField("full_name", "string", False),
            DiscoveredEntityField("consumer_type", "string", False),
            DiscoveredEntityField("email", "string", True),
            DiscoveredEntityField("phone", "string", True),
            DiscoveredEntityField("billing_cycle", "string", True),
            DiscoveredEntityField("lifecycle_status", "string", False),
        ),
    )
    premise_schema = DiscoveredEntitySchema(
        name="Premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        primary_key="premise_code",
        description="Physical service premises and geographic location directory.",
        fields=(
            DiscoveredEntityField("premise_code", "string", False),
            DiscoveredEntityField("street_address", "string", True),
            DiscoveredEntityField("city", "string", True),
            DiscoveredEntityField("state_region", "string", True),
            DiscoveredEntityField("postal_code", "string", True),
            DiscoveredEntityField("premise_type", "string", True),
        ),
    )
    service_point_schema = DiscoveredEntitySchema(
        name="ServicePoints",
        canonical_entity_type=CanonicalSyncEntityType.SERVICE_POINT,
        primary_key="service_point_code",
        description="Physical utility delivery points linking Premises and Consumer accounts.",
        fields=(
            DiscoveredEntityField("service_point_code", "string", False),
            DiscoveredEntityField("premise_code", "string", True),
            DiscoveredEntityField("account_number", "string", True),
            DiscoveredEntityField("commodity_type", "string", False),
            DiscoveredEntityField("voltage_level", "string", True),
            DiscoveredEntityField("lifecycle_status", "string", False),
        ),
    )
    meter_schema = DiscoveredEntitySchema(
        name="MeterAssets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        primary_key="meter_serial",
        description="Authoritative meter hardware registry (SCD Type-2) with CT/PT & timezone specs.",
        fields=(
            DiscoveredEntityField("meter_serial", "string", False),
            DiscoveredEntityField("service_point_code", "string", True),
            DiscoveredEntityField("manufacturer", "string", True),
            DiscoveredEntityField("model_code", "string", True),
            DiscoveredEntityField("iana_timezone", "string", False),
            DiscoveredEntityField("multiplier", "number", False),
            DiscoveredEntityField("lifecycle_status", "string", False),
        ),
    )
    hes_binding_schema = DiscoveredEntitySchema(
        name="MeterHesBindings",
        canonical_entity_type=CanonicalSyncEntityType.METER_HES_BINDING,
        primary_key="meter_serial",
        description="Operational AMI Head-End System routing bindings for meter serials.",
        fields=(
            DiscoveredEntityField("meter_serial", "string", False),
            DiscoveredEntityField("hes_vendor", "string", False),
            DiscoveredEntityField("hes_endpoint_key", "string", False),
            DiscoveredEntityField("hes_device_id", "string", False),
            DiscoveredEntityField("protocol", "string", False),
        ),
    )
    topology_schema = DiscoveredEntitySchema(
        name="GridTopology",
        canonical_entity_type=CanonicalSyncEntityType.GRID_TOPOLOGY,
        primary_key="service_point_code",
        description="GIS electrical network connectivity (Substation -> Feeder -> Transformer).",
        fields=(
            DiscoveredEntityField("service_point_code", "string", False),
            DiscoveredEntityField("substation_id", "string", True),
            DiscoveredEntityField("feeder_id", "string", True),
            DiscoveredEntityField("transformer_id", "string", True),
            DiscoveredEntityField("phase_configuration", "string", True),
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
    if norm in ("sap_isu", "sap", "erp", "oracle_ccb"):
        return (
            consumer_schema,
            premise_schema,
            service_point_schema,
            meter_schema,
            service_order_schema,
            work_order_schema,
        )
    if norm in ("esri_gis", "gis"):
        return (topology_schema, premise_schema)
    if norm in ("landis_gyr", "itron", "siemens", "zonos", "sensus", "hes"):
        return (hes_binding_schema, readings_schema)
    if norm in ("oracle_mdm", "itron_ee", "mdm"):
        return (readings_schema,)
    if norm in ("oms", "utility_oms", "ibm_maximo", "eam"):
        return (work_order_schema, service_order_schema)
    return (meter_schema, readings_schema)


def _health_probe_url(endpoint_url: str) -> str:
    stripped = endpoint_url.strip().rstrip("/")
    parsed = urlsplit(stripped)
    if not parsed.path or parsed.path == "/":
        return f"{stripped}/health"
    return f"{parsed.scheme}://{parsed.netloc}/health"


def _parse_canonical_entity_type(raw: object) -> CanonicalSyncEntityType | None:
    if isinstance(raw, str):
        candidate = raw.strip().upper()
        for member in CanonicalSyncEntityType:
            if member.value == candidate:
                return member
    return None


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
                f_type = field_item.get("field_type") or field_item.get("type")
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
            safe_url = sanitize_url_for_logging(url)
            http_err = build_http_domain_error(
                snap.status_code,
                operation="Connection probe",
                target_url=safe_url,
                headers=snap.headers,
            )
            if http_err is None:
                return Result.ok(f"HTTP {snap.status_code} OK ({safe_url})")
            if isinstance(http_err, (HttpAuthExpiredError, HttpAuthForbiddenError)):
                return Result.fail(http_err)
            last_error = http_err
        if last_error is not None:
            return Result.fail(last_error)
        return Result.fail(
            TransientError(
                code="CONNECTION_PROBE_FAILED",
                message=f"Unable to probe endpoint '{sanitize_url_for_logging(endpoint_url)}'.",
                remediation_hint="Verify endpoint URL and network connectivity.",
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
        safe_discovery_url = sanitize_url_for_logging(discovery_url)
        res = await self._http.request("GET", discovery_url, headers=headers)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        snap = res.unwrap()
        if 200 <= snap.status_code < 300:
            try:
                decoded = json.loads(snap.text)
            except ValueError:
                decoded = None
            parsed = _parse_discovered_entities(decoded)
            if parsed is not None:
                return Result.ok(parsed)
            return Result.fail(
                InvalidResponsePayloadError(
                    code="DISCOVERY_INVALID_PAYLOAD",
                    message=(
                        f"Discovery endpoint '{safe_discovery_url}' returned an invalid "
                        "entities payload."
                    ),
                    remediation_hint="Return a JSON object containing an 'entities' list.",
                    target_url=safe_discovery_url,
                )
            )
        if snap.status_code in (404, 405, 501):
            logger.info(
                "entity_discovery_using_vendor_catalog_fallback",
                vendor=vendor,
                discovery_url=safe_discovery_url,
                status_code=snap.status_code,
            )
            return Result.ok(_default_vendor_catalog(vendor))
        http_err = build_http_domain_error(
            snap.status_code,
            operation="Entity discovery",
            target_url=safe_discovery_url,
            headers=snap.headers,
        )
        if http_err is None:
            return Result.ok(())
        return Result.fail(http_err)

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
        if (
            not clean_entity
            or "/" in clean_entity
            or "\\" in clean_entity
            or ".." in clean_entity
            or "?" in clean_entity
            or "#" in clean_entity
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_ENTITY_NAME",
                    message=f"Entity name '{clean_entity}' is not a valid URL path segment.",
                    remediation_hint="Provide a single entity identifier without path separators or query characters.",
                )
            )
        url = f"{base}/discovery/entities/{quote(clean_entity, safe='')}"
        safe_url = sanitize_url_for_logging(url)
        params: dict[str, str] | None = {"cursor": cursor} if cursor else None
        res = await self._http.request("GET", url, headers=headers, params=params)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        snap = res.unwrap()
        http_err = build_http_domain_error(
            snap.status_code,
            operation=f"Fetching entity '{clean_entity}'",
            target_url=safe_url,
            headers=snap.headers,
        )
        if http_err is not None:
            return Result.fail(http_err)
        try:
            decoded = json.loads(snap.text)
        except ValueError as exc:
            return Result.fail(
                InvalidResponsePayloadError(
                    code="ENTITY_FETCH_INVALID_JSON",
                    message=f"Entity '{clean_entity}' response was not valid JSON: {exc}",
                    remediation_hint="Ensure the external endpoint returns a JSON object with a 'records' array.",
                    target_url=safe_url,
                )
            )
        if not isinstance(decoded, dict):
            return Result.fail(
                InvalidResponsePayloadError(
                    code="ENTITY_FETCH_INVALID_PAYLOAD",
                    message=f"Entity '{clean_entity}' response must be a JSON object.",
                    remediation_hint="Return {'records': [...], 'next_cursor': '...'} from the endpoint.",
                    target_url=safe_url,
                )
            )
        raw_records = decoded.get("records")
        if not isinstance(raw_records, list):
            return Result.fail(
                InvalidResponsePayloadError(
                    code="ENTITY_FETCH_MISSING_RECORDS",
                    message=f"Entity '{clean_entity}' response is missing a 'records' list.",
                    remediation_hint="Return a JSON list under the 'records' field.",
                    target_url=safe_url,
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
    "ResolvedConnectionAuth",
    "resolve_connection_auth",
]
