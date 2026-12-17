"""Industry-agnostic REST entity discovery & batch extraction port + generic connector."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Protocol
from urllib.parse import quote, urlsplit, urlunsplit

import structlog

from http_client import (
    HttpAuthExpiredError,
    HttpAuthForbiddenError,
    HttpClientPort,
    InvalidResponsePayloadError,
    build_http_domain_error,
)
from security import sanitize_url_for_logging
from seedwork import (
    DomainError,
    JsonDict,
    Result,
    TransientError,
    ValidationError,
)

logger = structlog.get_logger(__name__)

_CANONICAL_ENTITY_TOKEN_RE = re.compile(r"^[A-Z][A-Z0-9_]{1,63}$")
_ENTITY_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


@dataclass(frozen=True)
class DiscoveredEntityField:
    """Single field schema reported by an external system during entity discovery."""

    name: str
    field_type: str
    nullable: bool = True


@dataclass(frozen=True)
class DiscoveredEntitySchema:
    """Entity metadata discovered from an external endpoint."""

    name: str
    canonical_entity_type: str | None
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


class EntityDiscoveryCatalogPort(Protocol):
    """Vertical IoC plugin supplying canonical type normalization & fallback vendor catalogs."""

    def normalize_canonical_entity_type(self, raw_type: str) -> str | None: ...

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]: ...


class EmptyDiscoveryCatalog:
    """Fail-closed default Layer-1 catalog (zero known canonical types, zero vendor fallbacks)."""

    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        _ = raw_type
        return None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        _ = vendor
        return ()


class EntityDiscoveryPort(Protocol):
    """Hexagonal port for testing external connections, discovering schemas, and fetching pages."""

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


def _normalize_base_endpoint_url(endpoint_url: str) -> Result[str, DomainError]:
    stripped = endpoint_url.strip()
    try:
        parsed = urlsplit(stripped)
        _ = parsed.port
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message=f"Endpoint URL is malformed: {exc}",
                remediation_hint="Provide a valid HTTP or HTTPS endpoint URL.",
            )
        )
    if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message="Endpoint URL must be an absolute HTTP or HTTPS URL with a valid host.",
                remediation_hint="Provide a full HTTP or HTTPS endpoint URL.",
            )
        )
    if parsed.username is not None or parsed.password is not None:
        return Result.fail(
            ValidationError(
                code="EMBEDDED_URL_CREDENTIALS",
                message="Endpoint URL must not contain embedded userinfo credentials.",
                remediation_hint="Store credentials in secret_store instead of URL userinfo.",
            )
        )
    clean_path = parsed.path.rstrip("/")
    return Result.ok(urlunsplit((parsed.scheme.lower(), parsed.netloc, clean_path, "", "")))


def _health_probe_url(base_url: str) -> str:
    parsed = urlsplit(base_url)
    if not parsed.path or parsed.path == "/":
        return f"{base_url}/health"
    return f"{parsed.scheme}://{parsed.netloc}/health"


def _sanitize_fallback_schemas(
    schemas: tuple[DiscoveredEntitySchema, ...],
) -> tuple[DiscoveredEntitySchema, ...]:
    sanitized: list[DiscoveredEntitySchema] = []
    for schema in schemas:
        raw_type = schema.canonical_entity_type
        if raw_type is not None and not _CANONICAL_ENTITY_TOKEN_RE.fullmatch(raw_type):
            logger.error(
                "discovery_catalog_fallback_malformed_canonical_type",
                entity_name=schema.name,
                returned_type=raw_type,
            )
            sanitized.append(replace(schema, canonical_entity_type=None))
        else:
            sanitized.append(schema)
    return tuple(sanitized)


def _normalize_with_catalog(
    raw: object,
    *,
    entity_name: str,
    catalog: EntityDiscoveryCatalogPort,
) -> str | None:
    if not isinstance(raw, str):
        return None
    normalized = catalog.normalize_canonical_entity_type(raw)
    if normalized is None:
        return None
    if not _CANONICAL_ENTITY_TOKEN_RE.fullmatch(normalized):
        logger.error(
            "discovery_catalog_returned_malformed_canonical_type",
            entity_name=entity_name,
            returned_type=normalized,
        )
        return None
    return normalized


def _parse_discovered_entities(
    raw_payload: object,
    *,
    catalog: EntityDiscoveryCatalogPort,
) -> tuple[DiscoveredEntitySchema, ...] | None:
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
        clean_name = name_val.strip()
        if ".." in clean_name or not _ENTITY_SEGMENT_RE.fullmatch(clean_name):
            logger.error("discovery_dropped_invalid_entity_name", entity_name=clean_name)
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
                name=clean_name,
                canonical_entity_type=_normalize_with_catalog(
                    item.get("canonical_entity_type"),
                    entity_name=clean_name,
                    catalog=catalog,
                ),
                primary_key=pk_val.strip() if isinstance(pk_val, str) and pk_val.strip() else "id",
                description=desc_val.strip() if isinstance(desc_val, str) else "",
                fields=tuple(fields_list),
            )
        )
    return tuple(parsed)


class GenericRestDiscoveryConnector:
    """HTTP-backed discovery & master-data extraction connector implementing ``EntityDiscoveryPort``."""

    def __init__(
        self,
        http_client: HttpClientPort,
        *,
        catalog: EntityDiscoveryCatalogPort | None = None,
    ) -> None:
        self._http = http_client
        self._catalog: EntityDiscoveryCatalogPort = (
            catalog if catalog is not None else EmptyDiscoveryCatalog()
        )

    async def test_connection(
        self,
        endpoint_url: str,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> Result[str, DomainError]:
        base_res = _normalize_base_endpoint_url(endpoint_url)
        if base_res.is_err:
            return Result.fail(base_res.unwrap_err())
        base = base_res.unwrap()
        probe_candidates = (f"{base}/health", _health_probe_url(base), base)
        seen: set[str] = set()
        last_error: DomainError | None = None
        for url in probe_candidates:
            if url in seen:
                continue
            seen.add(url)
            res = await self._http.request("GET", url, headers=headers)
            if res.is_err:
                err = res.unwrap_err()
                if isinstance(err, ValidationError):
                    return Result.fail(err)
                last_error = err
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
        base_res = _normalize_base_endpoint_url(endpoint_url)
        if base_res.is_err:
            return Result.fail(base_res.unwrap_err())
        base = base_res.unwrap()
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
            parsed = _parse_discovered_entities(decoded, catalog=self._catalog)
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
            return Result.ok(
                _sanitize_fallback_schemas(self._catalog.fallback_entities_for_vendor(vendor))
            )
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
        base_res = _normalize_base_endpoint_url(endpoint_url)
        if base_res.is_err:
            return Result.fail(base_res.unwrap_err())
        base = base_res.unwrap()
        clean_entity = entity_name.strip()
        if (
            not clean_entity
            or ".." in clean_entity
            or not _ENTITY_SEGMENT_RE.fullmatch(clean_entity)
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_ENTITY_NAME",
                    message=f"Entity name '{clean_entity}' is not a valid URL path segment.",
                    remediation_hint=(
                        "Provide a single entity identifier matching "
                        "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$ without '..'."
                    ),
                )
            )
        url = f"{base}/discovery/entities/{quote(clean_entity, safe='')}"
        safe_url = sanitize_url_for_logging(url)
        clean_cursor = cursor.strip() if cursor and cursor.strip() else None
        params: dict[str, str] | None = {"cursor": clean_cursor} if clean_cursor else None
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
        records: list[JsonDict] = []
        dropped_non_dict = 0
        for rec in raw_records:
            if isinstance(rec, dict):
                records.append(rec)
            else:
                dropped_non_dict += 1
        if dropped_non_dict > 0:
            logger.error(
                "discovery_entity_batch_dropped_non_object_records",
                entity_name=clean_entity,
                dropped_count=dropped_non_dict,
                total_received=len(raw_records),
                target_url=safe_url,
            )
        next_cursor_raw = decoded.get("next_cursor")
        next_cursor = (
            next_cursor_raw.strip()
            if isinstance(next_cursor_raw, str) and next_cursor_raw.strip()
            else None
        )
        has_more_raw = decoded.get("has_more")
        can_advance = next_cursor is not None and next_cursor != clean_cursor
        has_more = (
            (has_more_raw and can_advance)
            if isinstance(has_more_raw, bool)
            else (can_advance and len(records) > 0)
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
    "EmptyDiscoveryCatalog",
    "EntityBatchPage",
    "EntityDiscoveryCatalogPort",
    "EntityDiscoveryPort",
    "GenericRestDiscoveryConnector",
]
