"""Deterministic, referentially consistent UtilityAssetRegistry shared across all component simulators."""

from __future__ import annotations

import base64
import binascii
import json
import threading
from collections import OrderedDict, deque
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from energy.entities.models import HesVendor
from seedwork import DomainError, JsonDict, Result, ValidationError

_DEFAULT_BASE_TIME_UTC = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
_MUTATION_HISTORY_LIMIT = 5_000
_MAX_DYNAMIC_ORDERS_PER_ENTITY = 2_000

_ENTITY_PRIMARY_KEYS: dict[str, str] = {
    "Consumers": "account_number",
    "Premises": "premise_code",
    "ServicePoints": "service_point_code",
    "GridTopology": "service_point_code",
    "MeterAssets": "meter_serial",
    "MeterHesBindings": "meter_serial",
    "ServiceOrders": "external_order_id",
    "WorkOrders": "external_work_order_id",
}
_UPSERT_ENTITIES: frozenset[str] = frozenset(
    {"Consumers", "Premises", "ServicePoints", "GridTopology", "MeterAssets", "MeterHesBindings"}
)

_HES_VENDORS_ROTATION: tuple[HesVendor, ...] = (
    HesVendor.LANDIS_GYR,
    HesVendor.ITRON,
    HesVendor.SIEMENS,
    HesVendor.ZONOS,
)

_VENDOR_META: dict[HesVendor, tuple[str, str, str, str, str]] = {
    HesVendor.LANDIS_GYR: ("Landis+Gyr", "E650-S4x", "LG", "lg-north-hes", "SFTP"),
    HesVendor.ITRON: ("Itron", "OpenWay-Riva", "ITR", "itron-west-hes", "SOAP"),
    HesVendor.SIEMENS: ("Siemens", "EnergyIP-S3", "SIE", "siemens-east-hes", "REST"),
    HesVendor.ZONOS: ("ZONOS", "DLMS-Z4", "ZON", "zonos-south-hes", "REST"),
}

_ENTITY_ALIASES: dict[str, str] = {
    "consumers": "Consumers",
    "consumer": "Consumers",
    "premises": "Premises",
    "premise": "Premises",
    "servicepoints": "ServicePoints",
    "service_points": "ServicePoints",
    "servicepoint": "ServicePoints",
    "gridtopology": "GridTopology",
    "grid_topology": "GridTopology",
    "meterassets": "MeterAssets",
    "meter_assets": "MeterAssets",
    "meters": "MeterAssets",
    "meterhesbindings": "MeterHesBindings",
    "meter_hes_bindings": "MeterHesBindings",
    "serviceorders": "ServiceOrders",
    "service_orders": "ServiceOrders",
    "workorders": "WorkOrders",
    "work_orders": "WorkOrders",
}

_ENTITY_SCHEMAS: dict[str, JsonDict] = {
    "Consumers": {
        "name": "Consumers",
        "canonical_entity_type": "CONSUMER",
        "primary_key": "account_number",
        "description": "Authoritative customer and billing account master directory.",
        "fields": [
            {"name": "account_number", "field_type": "string", "nullable": False},
            {"name": "full_name", "field_type": "string", "nullable": False},
            {"name": "consumer_type", "field_type": "string", "nullable": False},
            {"name": "email", "field_type": "string", "nullable": True},
            {"name": "phone", "field_type": "string", "nullable": True},
            {"name": "billing_cycle", "field_type": "string", "nullable": True},
            {"name": "lifecycle_status", "field_type": "string", "nullable": False},
        ],
    },
    "Premises": {
        "name": "Premises",
        "canonical_entity_type": "PREMISE",
        "primary_key": "premise_code",
        "description": "Physical service premises and geographic location directory.",
        "fields": [
            {"name": "premise_code", "field_type": "string", "nullable": False},
            {"name": "street_address", "field_type": "string", "nullable": True},
            {"name": "city", "field_type": "string", "nullable": True},
            {"name": "state_region", "field_type": "string", "nullable": True},
            {"name": "postal_code", "field_type": "string", "nullable": True},
            {"name": "premise_type", "field_type": "string", "nullable": True},
        ],
    },
    "ServicePoints": {
        "name": "ServicePoints",
        "canonical_entity_type": "SERVICE_POINT",
        "primary_key": "service_point_code",
        "description": "Physical utility delivery points linking Premises and Consumer accounts.",
        "fields": [
            {"name": "service_point_code", "field_type": "string", "nullable": False},
            {"name": "premise_code", "field_type": "string", "nullable": True},
            {"name": "account_number", "field_type": "string", "nullable": True},
            {"name": "commodity_type", "field_type": "string", "nullable": False},
            {"name": "voltage_level", "field_type": "string", "nullable": True},
            {"name": "lifecycle_status", "field_type": "string", "nullable": False},
        ],
    },
    "GridTopology": {
        "name": "GridTopology",
        "canonical_entity_type": "GRID_TOPOLOGY",
        "primary_key": "service_point_code",
        "description": "Electrical distribution feeder, substation, and transformer hierarchy.",
        "fields": [
            {"name": "service_point_code", "field_type": "string", "nullable": False},
            {"name": "substation_id", "field_type": "string", "nullable": True},
            {"name": "feeder_id", "field_type": "string", "nullable": True},
            {"name": "transformer_id", "field_type": "string", "nullable": True},
            {"name": "phase_configuration", "field_type": "string", "nullable": True},
        ],
    },
    "MeterAssets": {
        "name": "MeterAssets",
        "canonical_entity_type": "METER_ASSET",
        "primary_key": "meter_serial",
        "description": "Authoritative meter hardware registry (SCD Type-2) with CT/PT & timezone specs.",
        "fields": [
            {"name": "meter_serial", "field_type": "string", "nullable": False},
            {"name": "service_point_code", "field_type": "string", "nullable": True},
            {"name": "manufacturer", "field_type": "string", "nullable": True},
            {"name": "model_code", "field_type": "string", "nullable": True},
            {"name": "iana_timezone", "field_type": "string", "nullable": False},
            {"name": "multiplier", "field_type": "number", "nullable": False},
            {"name": "lifecycle_status", "field_type": "string", "nullable": False},
        ],
    },
    "MeterHesBindings": {
        "name": "MeterHesBindings",
        "canonical_entity_type": "METER_HES_BINDING",
        "primary_key": "meter_serial",
        "description": "Active Head-End System device routing bindings per meter serial.",
        "fields": [
            {"name": "meter_serial", "field_type": "string", "nullable": False},
            {"name": "hes_vendor", "field_type": "string", "nullable": False},
            {"name": "hes_endpoint_key", "field_type": "string", "nullable": False},
            {"name": "hes_device_id", "field_type": "string", "nullable": False},
            {"name": "protocol", "field_type": "string", "nullable": False},
        ],
    },
    "ServiceOrders": {
        "name": "ServiceOrders",
        "canonical_entity_type": "SERVICE_ORDER",
        "primary_key": "external_order_id",
        "description": "CIS/ERP connect, disconnect, and meter-exchange service orders.",
        "fields": [
            {"name": "external_order_id", "field_type": "string", "nullable": False},
            {"name": "service_point_id", "field_type": "string", "nullable": False},
            {"name": "order_type", "field_type": "string", "nullable": False},
            {"name": "status", "field_type": "string", "nullable": False},
            {"name": "meter_serial", "field_type": "string", "nullable": True},
            {"name": "premise_id", "field_type": "string", "nullable": True},
        ],
    },
    "WorkOrders": {
        "name": "WorkOrders",
        "canonical_entity_type": "WORK_ORDER",
        "primary_key": "external_work_order_id",
        "description": "Field crew inspection, repair, and replacement work orders.",
        "fields": [
            {"name": "external_work_order_id", "field_type": "string", "nullable": False},
            {"name": "service_point_id", "field_type": "string", "nullable": False},
            {"name": "work_type", "field_type": "string", "nullable": False},
            {"name": "status", "field_type": "string", "nullable": False},
            {"name": "priority", "field_type": "integer", "nullable": False},
            {"name": "meter_serial", "field_type": "string", "nullable": True},
            {"name": "assigned_crew", "field_type": "string", "nullable": True},
        ],
    },
}


class FleetScale(StrEnum):
    """Preset fleet sizes for deterministic UtilityAssetRegistry generation."""

    MINI = "MINI"
    STANDARD = "STANDARD"
    HIGH_VOLUME = "HIGH_VOLUME"

    @property
    def meter_count(self) -> int:
        if self is FleetScale.MINI:
            return 20
        if self is FleetScale.STANDARD:
            return 200
        return 5_000


DEFAULT_LOCAL_SIMULATOR_SCALE: FleetScale = FleetScale.STANDARD
DEFAULT_LOCAL_SIMULATOR_SEED: int = 42


@dataclass(frozen=True)
class EntityPageSlice:
    """One opaque-cursor paginated entity slice returned by UtilityAssetRegistry."""

    entity_name: str
    records: tuple[JsonDict, ...]
    previous_cursor: str | None
    next_cursor: str | None
    has_more: bool


@dataclass(frozen=True)
class MutationEvent:
    """Bounded change-log entry capturing one deterministic registry mutation."""

    seq: int
    entity_name: str
    record: JsonDict
    recorded_at_utc: datetime


def encode_cursor(offset: int) -> str:
    """Encode a non-negative integer offset into an opaque URL-safe base64 cursor."""
    raw = json.dumps({"o": offset}, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def decode_cursor(cursor: str) -> Result[int, DomainError]:
    """Decode and strictly validate an opaque base64 pagination cursor."""
    cleaned = cursor.strip()
    if not cleaned:
        return Result.ok(0)
    try:
        padded = cleaned + "=" * (-len(cleaned) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        decoded: object = json.loads(raw.decode("utf-8"))
    except (binascii.Error, UnicodeDecodeError, ValueError):
        return Result.fail(
            ValidationError(
                code="INVALID_CURSOR",
                message=f"Malformed pagination cursor '{cleaned}'.",
                remediation_hint="Pass the exact opaque next_cursor returned by the previous page.",
            )
        )
    if not isinstance(decoded, dict):
        return Result.fail(
            ValidationError(
                code="INVALID_CURSOR",
                message="Pagination cursor payload must decode to an object.",
                remediation_hint="Pass the exact opaque next_cursor returned by the previous page.",
            )
        )
    offset = decoded.get("o")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        return Result.fail(
            ValidationError(
                code="INVALID_CURSOR",
                message="Pagination cursor offset must be a non-negative integer.",
                remediation_hint="Pass a valid cursor or omit cursor to start from offset 0.",
            )
        )
    return Result.ok(offset)


def canonicalize_entity_name(entity_name: str) -> str | None:
    """Resolve case-insensitive or snake_case entity names to their canonical name."""
    return _ENTITY_ALIASES.get(entity_name.strip().lower())


def _build_dirty_record(entity_name: str, seq: int) -> JsonDict:
    """Synthesize a deliberately invalid record when HealthProfile.DEGRADED injects bad data."""
    if entity_name == "ServiceOrders":
        return {
            "external_order_id": f"CORRUPT-SO-{seq:05d}",
            "service_point_id": "",
            "order_type": "INVALID_ORDER_TYPE",
            "status": "RECEIVED",
        }
    if entity_name == "WorkOrders":
        return {
            "external_work_order_id": f"CORRUPT-WO-{seq:05d}",
            "service_point_id": "",
            "work_type": "UNKNOWN_WORK_TYPE",
            "status": "OPEN",
            "priority": -1,
        }
    if entity_name == "MeterAssets":
        return {
            "meter_serial": "",
            "service_point_code": "SP-UNKNOWN-999999",
            "iana_timezone": "Invalid/Timezone",
            "multiplier": -5.0,
            "lifecycle_status": "ENERGIZED",
        }
    return {"corrupt_record": True, "entity": entity_name, "seq": seq}


class UtilityAssetRegistry:
    """Single deterministic, thread-safe source of truth for simulated utility entities."""

    def __init__(
        self,
        *,
        scale: FleetScale = FleetScale.STANDARD,
        seed: int = 42,
        base_time_utc: datetime = _DEFAULT_BASE_TIME_UTC,
        max_dynamic_orders: int = _MAX_DYNAMIC_ORDERS_PER_ENTITY,
    ) -> None:
        if isinstance(seed, bool):
            raise ValueError("seed must be an int, not bool")
        if base_time_utc.tzinfo is None or base_time_utc.utcoffset() is None:
            raise ValueError("base_time_utc must be timezone-aware UTC")
        if isinstance(max_dynamic_orders, bool) or max_dynamic_orders < 1:
            raise ValueError("max_dynamic_orders must be >= 1")
        self._scale = scale
        self._seed = seed
        self._base_time_utc = base_time_utc.astimezone(UTC)
        self._max_dynamic_orders = max_dynamic_orders
        self._lock = threading.RLock()
        self._entities: dict[str, list[JsonDict]] = {}
        self._dynamic_orders: dict[str, OrderedDict[str, JsonDict]] = {}
        self._entity_pk_index: dict[str, dict[str, int]] = {}
        self._meters_by_sp: dict[str, list[str]] = {}
        self._topology_by_meter: dict[str, JsonDict] = {}
        self._meters_by_vendor: dict[HesVendor, list[JsonDict]] = {}
        self._mutations: deque[MutationEvent] = deque(maxlen=_MUTATION_HISTORY_LIMIT)
        self._mutation_seq = 0
        self._build_world()

    @property
    def scale(self) -> FleetScale:
        return self._scale

    @property
    def seed(self) -> int:
        return self._seed

    @property
    def mutation_count(self) -> int:
        with self._lock:
            return self._mutation_seq

    @property
    def recent_mutations(self) -> tuple[MutationEvent, ...]:
        with self._lock:
            return tuple(self._mutations)

    def _build_world(self) -> None:
        meter_count = self._scale.meter_count
        substation_count = max(2, min(10, meter_count // 20))
        feeder_count = max(4, min(40, meter_count // 5))
        base_iso = self._base_time_utc.isoformat()

        consumers: list[JsonDict] = []
        premises: list[JsonDict] = []
        service_points: list[JsonDict] = []
        grid_topology: list[JsonDict] = []
        meter_assets: list[JsonDict] = []
        meter_hes_bindings: list[JsonDict] = []
        service_orders: list[JsonDict] = []
        work_orders: list[JsonDict] = []
        topology_by_meter: dict[str, JsonDict] = {}
        meters_by_vendor: dict[HesVendor, list[JsonDict]] = {
            vendor: [] for vendor in _HES_VENDORS_ROTATION
        }

        order_types = ("REMOTE_CONNECT", "REMOTE_DISCONNECT", "METER_SWAP")
        work_types = ("METER_INSPECTION", "METER_REPLACEMENT", "TAMPER_INVESTIGATION")
        phases = ("A", "B", "C", "ABC")

        for idx in range(meter_count):
            seq = idx + 1
            vendor = _HES_VENDORS_ROTATION[idx % len(_HES_VENDORS_ROTATION)]
            mfr, model_code, prefix, endpoint_key, protocol = _VENDOR_META[vendor]

            acct_num = f"ACCT-{self._seed:02d}{seq:05d}"
            prem_code = f"PREM-{seq:05d}"
            sp_code = f"SP-{seq:05d}"
            meter_serial = f"{prefix}-{self._seed:02d}{seq:05d}"

            sub_idx = (idx % substation_count) + 1
            fdr_idx = (idx % feeder_count) + 1
            tx_idx = (idx % 5) + 1
            substation_id = f"SUB-NORTH-{sub_idx:02d}"
            feeder_id = f"FDR-NORTH-{fdr_idx:02d}"
            transformer_id = f"TX-{fdr_idx:02d}{tx_idx:02d}"

            is_commercial = idx % 5 == 0
            is_solar = idx % 10 == 0
            iana_tz = "America/Chicago" if idx % 2 == 0 else "America/New_York"

            consumers.append(
                {
                    "account_number": acct_num,
                    "full_name": (
                        f"Commercial Facility {seq:04d} LLC"
                        if is_commercial
                        else f"Utility Customer {seq:04d}"
                    ),
                    "consumer_type": "COMMERCIAL" if is_commercial else "RESIDENTIAL",
                    "email": f"customer-{seq:05d}@example-utility.test",
                    "phone": f"+1-512-555-{seq % 10000:04d}",
                    "billing_cycle": f"CYCLE-{(idx % 4) + 1:02d}",
                    "lifecycle_status": "ACTIVE",
                }
            )
            premises.append(
                {
                    "premise_code": prem_code,
                    "street_address": f"{100 + seq} Gridline Ave",
                    "city": "Austin",
                    "state_region": "TX",
                    "postal_code": f"787{(idx % 90) + 10:02d}",
                    "premise_type": "COMMERCIAL" if is_commercial else "RESIDENTIAL",
                }
            )
            service_points.append(
                {
                    "service_point_code": sp_code,
                    "premise_code": prem_code,
                    "account_number": acct_num,
                    "commodity_type": "ELECTRIC",
                    "voltage_level": "480V" if is_commercial else "240V",
                    "lifecycle_status": "ENERGIZED",
                }
            )
            topo_rec: JsonDict = {
                "service_point_code": sp_code,
                "substation_id": substation_id,
                "feeder_id": feeder_id,
                "transformer_id": transformer_id,
                "phase_configuration": phases[idx % len(phases)],
            }
            grid_topology.append(topo_rec)

            meter_rec: JsonDict = {
                "meter_serial": meter_serial,
                "service_point_code": sp_code,
                "manufacturer": mfr,
                "model_code": model_code,
                "iana_timezone": iana_tz,
                "multiplier": 2.0 if is_commercial else 1.0,
                "lifecycle_status": "ENERGIZED",
                "is_solar_bidirectional": is_solar,
                "updated_at_utc": base_iso,
            }
            meter_assets.append(meter_rec)
            meters_by_vendor[vendor].append(meter_rec)
            topology_by_meter[meter_serial] = topo_rec

            meter_hes_bindings.append(
                {
                    "meter_serial": meter_serial,
                    "hes_vendor": vendor.value,
                    "hes_endpoint_key": endpoint_key,
                    "hes_device_id": f"{prefix}-DEV-{seq:05d}",
                    "protocol": protocol,
                }
            )

            if idx % 2 == 0:
                order_ts = (self._base_time_utc + timedelta(minutes=idx)).isoformat()
                service_orders.append(
                    {
                        "external_order_id": f"CIS-SO-{self._seed:02d}{seq:05d}",
                        "service_point_id": sp_code,
                        "order_type": order_types[idx % len(order_types)],
                        "status": "VALIDATED" if idx % 4 == 0 else "RECEIVED",
                        "meter_serial": meter_serial,
                        "premise_id": prem_code,
                        "requested_at_utc": order_ts,
                        "updated_at_utc": order_ts,
                    }
                )
            if idx % 4 == 0:
                wo_ts = (self._base_time_utc + timedelta(minutes=idx + 5)).isoformat()
                work_orders.append(
                    {
                        "external_work_order_id": f"EAM-WO-{self._seed:02d}{seq:05d}",
                        "service_point_id": sp_code,
                        "work_type": work_types[idx % len(work_types)],
                        "status": "DISPATCHED" if idx % 8 == 0 else "OPEN",
                        "priority": (idx % 3) + 1,
                        "meter_serial": meter_serial,
                        "premise_id": prem_code,
                        "assigned_crew": f"CREW-NORTH-{(idx % 5) + 1:02d}",
                        "created_at_utc": wo_ts,
                        "updated_at_utc": wo_ts,
                    }
                )

        self._entities = {
            "Consumers": consumers,
            "Premises": premises,
            "ServicePoints": service_points,
            "GridTopology": grid_topology,
            "MeterAssets": meter_assets,
            "MeterHesBindings": meter_hes_bindings,
            "ServiceOrders": service_orders,
            "WorkOrders": work_orders,
        }
        self._dynamic_orders = {
            "ServiceOrders": OrderedDict(),
            "WorkOrders": OrderedDict(),
        }
        self._entity_pk_index = {
            name: {str(rec[_ENTITY_PRIMARY_KEYS[name]]): idx for idx, rec in enumerate(records)}
            for name, records in self._entities.items()
        }
        meters_by_sp: dict[str, list[str]] = {}
        for m_rec in meter_assets:
            sp_key = str(m_rec["service_point_code"])
            meters_by_sp.setdefault(sp_key, []).append(str(m_rec["meter_serial"]))
        self._meters_by_sp = meters_by_sp
        self._topology_by_meter = topology_by_meter
        self._meters_by_vendor = meters_by_vendor
        self._mutations.clear()
        self._mutation_seq = 0

    def reset(self) -> None:
        """Deterministically rebuild the utility asset world and clear mutations."""
        with self._lock:
            self._build_world()

    def discover_entity_schemas(
        self,
        entity_names: Sequence[str] | None = None,
    ) -> tuple[JsonDict, ...]:
        """Return canonical discovery schema descriptors for the requested entities."""
        if entity_names is None:
            return tuple(_ENTITY_SCHEMAS.values())
        schemas: list[JsonDict] = []
        for raw_name in entity_names:
            canonical = canonicalize_entity_name(raw_name)
            if canonical is not None and canonical in _ENTITY_SCHEMAS:
                schemas.append(_ENTITY_SCHEMAS[canonical])
        return tuple(schemas)

    def meters_for_vendor(self, hes_vendor: HesVendor) -> tuple[JsonDict, ...]:
        """Return all MeterAsset dictionaries routed through a specific HES vendor."""
        with self._lock:
            return tuple(dict(rec) for rec in self._meters_by_vendor.get(hes_vendor, ()))

    def meter_serials_for_vendor(self, hes_vendor: HesVendor) -> tuple[str, ...]:
        """Return all meter serials belonging to one HES vendor."""
        with self._lock:
            return tuple(
                str(rec["meter_serial"]) for rec in self._meters_by_vendor.get(hes_vendor, ())
            )

    def all_meter_serials(self) -> tuple[str, ...]:
        """Return all seeded meter serials across every HES vendor."""
        with self._lock:
            return tuple(str(rec["meter_serial"]) for rec in self._entities["MeterAssets"])

    def topology_for_meter(self, meter_serial: str) -> JsonDict | None:
        """Look up the distribution feeder/transformer/service point for a meter serial."""
        with self._lock:
            rec = self._topology_by_meter.get(meter_serial)
            return dict(rec) if rec is not None else None

    def slice_entity(
        self,
        entity_name: str,
        *,
        cursor: str | None = None,
        page_size: int = 25,
        hes_vendor: HesVendor | None = None,
        inject_dirty: bool = False,
    ) -> Result[EntityPageSlice, DomainError]:
        """Return an opaque-cursor paginated slice of records for a canonical entity."""
        if isinstance(page_size, bool) or page_size < 1:
            return Result.fail(
                ValidationError(
                    code="INVALID_PAGE_SIZE",
                    message=f"page_size must be >= 1, got {page_size!r}.",
                    remediation_hint="Provide a positive integer page_size.",
                )
            )
        canonical = canonicalize_entity_name(entity_name)
        if canonical is None:
            return Result.fail(
                ValidationError(
                    code="UNKNOWN_ENTITY",
                    message=f"Unknown utility entity '{entity_name}'.",
                    remediation_hint="Query GET /discovery/entities to inspect supported entity names.",
                )
            )
        offset_res = decode_cursor(cursor) if cursor is not None else Result.ok(0)
        if offset_res.is_err:
            return Result.fail(offset_res.unwrap_err())
        offset = offset_res.unwrap()

        with self._lock:
            source = self._entities[canonical]
            if canonical in self._dynamic_orders:
                filtered = [*source, *self._dynamic_orders[canonical].values()]
            elif hes_vendor is not None and canonical == "MeterHesBindings":
                filtered = [rec for rec in source if rec.get("hes_vendor") == hes_vendor.value]
            elif hes_vendor is not None and canonical == "MeterAssets":
                filtered = list(self._meters_by_vendor.get(hes_vendor, ()))
            else:
                filtered = source

            page_records = [dict(rec) for rec in filtered[offset : offset + page_size]]
            next_offset = offset + len(page_records)
            has_more = next_offset < len(filtered)
            if inject_dirty and page_records:
                page_records.append(_build_dirty_record(canonical, next_offset))

        return Result.ok(
            EntityPageSlice(
                entity_name=canonical,
                records=tuple(page_records),
                previous_cursor=cursor,
                next_cursor=encode_cursor(next_offset),
                has_more=has_more,
            )
        )

    def record_mutation(
        self,
        entity_name: str,
        record: JsonDict,
        *,
        recorded_at_utc: datetime | None = None,
    ) -> Result[MutationEvent, DomainError]:
        """Append a newly mutated entity record cleanly to both entity state and bounded history."""
        canonical = canonicalize_entity_name(entity_name)
        if canonical is None:
            return Result.fail(
                ValidationError(
                    code="UNKNOWN_ENTITY",
                    message=f"Cannot record mutation for unknown entity '{entity_name}'.",
                    remediation_hint="Use a canonical utility entity name.",
                )
            )
        ts = (recorded_at_utc or datetime.now(UTC)).astimezone(UTC)
        pk_field = _ENTITY_PRIMARY_KEYS[canonical]
        with self._lock:
            self._mutation_seq += 1
            cloned = dict(record)
            pk_val = str(cloned.get(pk_field) or "")
            entity_list = self._entities[canonical]
            pk_index = self._entity_pk_index[canonical]

            if canonical in self._dynamic_orders:
                dyn = self._dynamic_orders[canonical]
                dyn_key = pk_val or f"__seq_{self._mutation_seq}"
                dyn[dyn_key] = cloned
                dyn.move_to_end(dyn_key)
                while len(dyn) > self._max_dynamic_orders:
                    dyn.popitem(last=False)
            elif canonical in _UPSERT_ENTITIES and pk_val and pk_val in pk_index:
                old_rec = entity_list[pk_index[pk_val]]
                entity_list[pk_index[pk_val]] = cloned
                if canonical == "GridTopology":
                    for meter_serial in self._meters_by_sp.get(pk_val, ()):
                        self._topology_by_meter[meter_serial] = cloned
                elif canonical == "MeterAssets":
                    old_sp = str(old_rec.get("service_point_code") or "")
                    new_sp = str(cloned.get("service_point_code") or "")
                    if old_sp != new_sp:
                        if old_sp and old_sp in self._meters_by_sp:
                            self._meters_by_sp[old_sp] = [
                                s for s in self._meters_by_sp[old_sp] if s != pk_val
                            ]
                        if new_sp:
                            self._meters_by_sp.setdefault(new_sp, []).append(pk_val)
                            topo_idx = self._entity_pk_index["GridTopology"].get(new_sp)
                            if topo_idx is not None:
                                self._topology_by_meter[pk_val] = self._entities["GridTopology"][
                                    topo_idx
                                ]
                    for vendor_meters in self._meters_by_vendor.values():
                        for idx, existing in enumerate(vendor_meters):
                            if str(existing.get("meter_serial")) == pk_val:
                                vendor_meters[idx] = cloned
                                break
            else:
                if pk_val:
                    pk_index[pk_val] = len(entity_list)
                entity_list.append(cloned)
                if canonical == "GridTopology" and pk_val:
                    for meter_serial in self._meters_by_sp.get(pk_val, ()):
                        self._topology_by_meter[meter_serial] = cloned
                elif canonical == "MeterAssets" and pk_val:
                    new_sp = str(cloned.get("service_point_code") or "")
                    if new_sp:
                        self._meters_by_sp.setdefault(new_sp, []).append(pk_val)
                        topo_idx = self._entity_pk_index["GridTopology"].get(new_sp)
                        if topo_idx is not None:
                            self._topology_by_meter[pk_val] = self._entities["GridTopology"][
                                topo_idx
                            ]
                    mfr = str(cloned.get("manufacturer") or "").lower()
                    vendor = (
                        HesVendor.ITRON
                        if "itron" in mfr
                        else HesVendor.SIEMENS
                        if "siemens" in mfr
                        else HesVendor.ZONOS
                        if "zonos" in mfr
                        else HesVendor.LANDIS_GYR
                    )
                    self._meters_by_vendor[vendor].append(cloned)

            event = MutationEvent(
                seq=self._mutation_seq,
                entity_name=canonical,
                record=cloned,
                recorded_at_utc=ts,
            )
            self._mutations.append(event)
            return Result.ok(event)

    def seed_alignment_records(self, *, count: int = 4) -> dict[str, tuple[JsonDict, ...]]:
        """Expose the first N deterministic records per entity for local cell seed parity."""
        limit = max(1, count)
        with self._lock:
            return {
                name: tuple(dict(rec) for rec in records[:limit])
                for name, records in self._entities.items()
            }
