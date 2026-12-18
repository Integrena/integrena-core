"""Explicit SQLAlchemy Data Mapper repositories for IEC 61968 CIM master data.

Consumers, Premises, Service Points, Meter-HES bindings, and GIS Grid Topology are mirrored
from upstream systems that sync independently, so they reference each other by business keys
(no cross-entity foreign keys). Each upsert is keyed by the entity's natural business key.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from energy.entities.models import (
    CommodityType,
    Consumer,
    ConsumerLifecycleStatus,
    ConsumerRepositoryPort,
    ConsumerType,
    GridTopology,
    GridTopologyRepositoryPort,
    MeterHesBinding,
    MeterHesBindingRepositoryPort,
    PhaseConfiguration,
    Premise,
    PremiseRepositoryPort,
    PremiseType,
    ServicePoint,
    ServicePointLifecycleStatus,
    ServicePointRepositoryPort,
)
from energy.entities.tables import (
    ConsumerRecord,
    GridTopologyRecord,
    MeterHesBindingRecord,
    PremiseRecord,
    ServicePointRecord,
)
from seedwork import ConflictError, DomainError, Result, ValidationError

_SERIAL_CHUNK_SIZE = 5000


def _concurrent_conflict(entity: str, key: str) -> ConflictError:
    return ConflictError(
        code="CONCURRENT_MASTER_DATA_CONFLICT",
        message=f"Concurrent {entity} upsert conflict for business key '{key}'.",
        remediation_hint="Retry the sync page so the upsert serializes cleanly.",
    )


def _invalid_lineage_ref(entity: str, key: str) -> ValidationError:
    return ValidationError(
        code="INVALID_LINEAGE_REFERENCE",
        message=f"{entity} '{key}' references a non-existent source_connection_id or source_event_id.",
        remediation_hint="Verify parent connection and raw event audit records exist.",
    )


# --- Consumer -------------------------------------------------------------------------------


def consumer_to_domain(record: ConsumerRecord) -> Consumer:
    return Consumer(
        id=record.id,
        account_number=record.account_number,
        full_name=record.full_name,
        consumer_type=ConsumerType(record.consumer_type),
        email=record.email,
        phone=record.phone,
        billing_cycle=record.billing_cycle,
        lifecycle_status=ConsumerLifecycleStatus(record.lifecycle_status),
        is_life_support=record.is_life_support,
        is_critical_infrastructure=record.is_critical_infrastructure,
        effective_from_utc=record.effective_from_utc,
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_consumer(record: ConsumerRecord, consumer: Consumer) -> None:
    record.full_name = consumer.full_name
    record.consumer_type = consumer.consumer_type.value
    record.email = consumer.email
    record.phone = consumer.phone
    record.billing_cycle = consumer.billing_cycle
    record.lifecycle_status = consumer.lifecycle_status.value
    record.is_life_support = consumer.is_life_support
    record.is_critical_infrastructure = consumer.is_critical_infrastructure
    record.effective_from_utc = consumer.effective_from_utc
    if consumer.source_connection_id is not None:
        record.source_connection_id = consumer.source_connection_id
    if consumer.source_event_id is not None:
        record.source_event_id = consumer.source_event_id
    record.updated_at_utc = consumer.updated_at_utc or datetime.now(UTC)


class SqlAlchemyConsumerRepository(ConsumerRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        record = await self._session.get(ConsumerRecord, consumer_id.strip())
        return None if record is None else consumer_to_domain(record)

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        stmt = select(ConsumerRecord).where(ConsumerRecord.account_number == account_number.strip())
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else consumer_to_domain(record)

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]:
        cleaned = list(dict.fromkeys(a.strip() for a in account_numbers if a.strip()))
        if not cleaned:
            return {}
        found: dict[str, Consumer] = {}
        for offset in range(0, len(cleaned), _SERIAL_CHUNK_SIZE):
            chunk = cleaned[offset : offset + _SERIAL_CHUNK_SIZE]
            stmt = select(ConsumerRecord).where(ConsumerRecord.account_number.in_(chunk))
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.account_number] = consumer_to_domain(row)
        return found

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        stmt = (
            select(ConsumerRecord)
            .where(ConsumerRecord.account_number == consumer.account_number)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = ConsumerRecord(id=consumer.id, account_number=consumer.account_number)
                    _apply_consumer(record, consumer)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(consumer_to_domain(record))
                _apply_consumer(existing, consumer)
                await self._session.flush()
                return Result.ok(consumer_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(_concurrent_conflict("Consumer", consumer.account_number))
        except ForeignKeyViolationError:
            return Result.fail(_invalid_lineage_ref("Consumer", consumer.account_number))


# --- Premise --------------------------------------------------------------------------------


def premise_to_domain(record: PremiseRecord) -> Premise:
    return Premise(
        id=record.id,
        premise_code=record.premise_code,
        street_address=record.street_address,
        city=record.city,
        state_region=record.state_region,
        postal_code=record.postal_code,
        country_code=record.country_code,
        premise_type=PremiseType(record.premise_type) if record.premise_type else None,
        latitude=record.latitude,
        longitude=record.longitude,
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_premise(record: PremiseRecord, premise: Premise) -> None:
    record.street_address = premise.street_address
    record.city = premise.city
    record.state_region = premise.state_region
    record.postal_code = premise.postal_code
    record.country_code = premise.country_code
    record.premise_type = premise.premise_type.value if premise.premise_type else None
    record.latitude = premise.latitude
    record.longitude = premise.longitude
    if premise.source_connection_id is not None:
        record.source_connection_id = premise.source_connection_id
    if premise.source_event_id is not None:
        record.source_event_id = premise.source_event_id
    record.updated_at_utc = premise.updated_at_utc or datetime.now(UTC)


class SqlAlchemyPremiseRepository(PremiseRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, premise_id: str) -> Premise | None:
        record = await self._session.get(PremiseRecord, premise_id.strip())
        return None if record is None else premise_to_domain(record)

    async def get_by_code(self, premise_code: str) -> Premise | None:
        stmt = select(PremiseRecord).where(PremiseRecord.premise_code == premise_code.strip())
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else premise_to_domain(record)

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]:
        stmt = (
            select(PremiseRecord)
            .where(PremiseRecord.premise_code == premise.premise_code)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = PremiseRecord(id=premise.id, premise_code=premise.premise_code)
                    _apply_premise(record, premise)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(premise_to_domain(record))
                _apply_premise(existing, premise)
                await self._session.flush()
                return Result.ok(premise_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(_concurrent_conflict("Premise", premise.premise_code))
        except ForeignKeyViolationError:
            return Result.fail(_invalid_lineage_ref("Premise", premise.premise_code))


# --- ServicePoint ---------------------------------------------------------------------------


def service_point_to_domain(record: ServicePointRecord) -> ServicePoint:
    return ServicePoint(
        id=record.id,
        service_point_code=record.service_point_code,
        premise_code=record.premise_code,
        account_number=record.account_number,
        commodity_type=CommodityType(record.commodity_type),
        voltage_level=record.voltage_level,
        service_class=record.service_class,
        lifecycle_status=ServicePointLifecycleStatus(record.lifecycle_status),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_service_point(record: ServicePointRecord, sp: ServicePoint) -> None:
    record.premise_code = sp.premise_code
    record.account_number = sp.account_number
    record.commodity_type = sp.commodity_type.value
    record.voltage_level = sp.voltage_level
    record.service_class = sp.service_class
    record.lifecycle_status = sp.lifecycle_status.value
    if sp.source_connection_id is not None:
        record.source_connection_id = sp.source_connection_id
    if sp.source_event_id is not None:
        record.source_event_id = sp.source_event_id
    record.updated_at_utc = sp.updated_at_utc or datetime.now(UTC)


class SqlAlchemyServicePointRepository(ServicePointRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        record = await self._session.get(ServicePointRecord, service_point_id.strip())
        return None if record is None else service_point_to_domain(record)

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        stmt = select(ServicePointRecord).where(
            ServicePointRecord.service_point_code == service_point_code.strip()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else service_point_to_domain(record)

    async def get_by_codes(self, service_point_codes: Sequence[str]) -> Mapping[str, ServicePoint]:
        cleaned = list(dict.fromkeys(c.strip() for c in service_point_codes if c.strip()))
        if not cleaned:
            return {}
        found: dict[str, ServicePoint] = {}
        for offset in range(0, len(cleaned), _SERIAL_CHUNK_SIZE):
            chunk = cleaned[offset : offset + _SERIAL_CHUNK_SIZE]
            stmt = select(ServicePointRecord).where(
                ServicePointRecord.service_point_code.in_(chunk)
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.service_point_code] = service_point_to_domain(row)
        return found

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        stmt = (
            select(ServicePointRecord)
            .where(ServicePointRecord.service_point_code == service_point.service_point_code)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = ServicePointRecord(
                        id=service_point.id,
                        service_point_code=service_point.service_point_code,
                    )
                    _apply_service_point(record, service_point)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(service_point_to_domain(record))
                _apply_service_point(existing, service_point)
                await self._session.flush()
                return Result.ok(service_point_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(
                _concurrent_conflict("ServicePoint", service_point.service_point_code)
            )
        except ForeignKeyViolationError:
            return Result.fail(
                _invalid_lineage_ref("ServicePoint", service_point.service_point_code)
            )


# --- MeterHesBinding ------------------------------------------------------------------------


def meter_hes_binding_to_domain(record: MeterHesBindingRecord) -> MeterHesBinding:
    return MeterHesBinding(
        id=record.id,
        meter_serial=record.meter_serial,
        hes_vendor=record.hes_vendor,
        hes_endpoint_key=record.hes_endpoint_key,
        hes_device_id=record.hes_device_id,
        protocol=record.protocol,
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_binding(record: MeterHesBindingRecord, binding: MeterHesBinding) -> None:
    record.hes_vendor = binding.hes_vendor
    record.hes_endpoint_key = binding.hes_endpoint_key
    record.hes_device_id = binding.hes_device_id
    record.protocol = binding.protocol
    if binding.source_connection_id is not None:
        record.source_connection_id = binding.source_connection_id
    if binding.source_event_id is not None:
        record.source_event_id = binding.source_event_id
    record.updated_at_utc = binding.updated_at_utc or datetime.now(UTC)


class SqlAlchemyMeterHesBindingRepository(MeterHesBindingRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None:
        stmt = select(MeterHesBindingRecord).where(
            MeterHesBindingRecord.meter_serial == meter_serial.strip()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else meter_hes_binding_to_domain(record)

    async def get_by_serials(self, meter_serials: Sequence[str]) -> Mapping[str, MeterHesBinding]:
        unique = sorted({s.strip() for s in meter_serials if s and s.strip()})
        found: dict[str, MeterHesBinding] = {}
        for idx in range(0, len(unique), _SERIAL_CHUNK_SIZE):
            chunk = unique[idx : idx + _SERIAL_CHUNK_SIZE]
            stmt = select(MeterHesBindingRecord).where(
                MeterHesBindingRecord.meter_serial.in_(chunk)
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.meter_serial] = meter_hes_binding_to_domain(row)
        return found

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]:
        if isinstance(limit, bool) or limit <= 0 or limit > 10_000:
            raise ValueError("limit must be an integer between 1 and 10000")
        safe_limit = limit
        stmt = select(MeterHesBindingRecord).where(
            MeterHesBindingRecord.hes_vendor == hes_vendor.strip().lower()
        )
        if hes_endpoint_key is not None:
            stmt = stmt.where(MeterHesBindingRecord.hes_endpoint_key == hes_endpoint_key.strip())
        if after_id is not None:
            stmt = stmt.where(MeterHesBindingRecord.id > after_id)
        stmt = stmt.order_by(MeterHesBindingRecord.id.asc()).limit(safe_limit)
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_hes_binding_to_domain(r) for r in rows)

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]:
        stmt = (
            select(MeterHesBindingRecord)
            .where(MeterHesBindingRecord.meter_serial == binding.meter_serial)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = MeterHesBindingRecord(id=binding.id, meter_serial=binding.meter_serial)
                    _apply_binding(record, binding)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(meter_hes_binding_to_domain(record))
                _apply_binding(existing, binding)
                await self._session.flush()
                return Result.ok(meter_hes_binding_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(_concurrent_conflict("MeterHesBinding", binding.meter_serial))
        except ForeignKeyViolationError:
            return Result.fail(_invalid_lineage_ref("MeterHesBinding", binding.meter_serial))


# --- GridTopology ---------------------------------------------------------------------------


def grid_topology_to_domain(record: GridTopologyRecord) -> GridTopology:
    return GridTopology(
        id=record.id,
        service_point_code=record.service_point_code,
        substation_id=record.substation_id,
        feeder_id=record.feeder_id,
        transformer_id=record.transformer_id,
        phase_configuration=(
            PhaseConfiguration(record.phase_configuration) if record.phase_configuration else None
        ),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_topology(record: GridTopologyRecord, topology: GridTopology) -> None:
    record.substation_id = topology.substation_id
    record.feeder_id = topology.feeder_id
    record.transformer_id = topology.transformer_id
    record.phase_configuration = (
        topology.phase_configuration.value if topology.phase_configuration else None
    )
    if topology.source_connection_id is not None:
        record.source_connection_id = topology.source_connection_id
    if topology.source_event_id is not None:
        record.source_event_id = topology.source_event_id
    record.updated_at_utc = topology.updated_at_utc or datetime.now(UTC)


class SqlAlchemyGridTopologyRepository(GridTopologyRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
        stmt = select(GridTopologyRecord).where(
            GridTopologyRecord.service_point_code == service_point_code.strip()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else grid_topology_to_domain(record)

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]:
        stmt = (
            select(GridTopologyRecord)
            .where(GridTopologyRecord.service_point_code == topology.service_point_code)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = GridTopologyRecord(
                        id=topology.id, service_point_code=topology.service_point_code
                    )
                    _apply_topology(record, topology)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(grid_topology_to_domain(record))
                _apply_topology(existing, topology)
                await self._session.flush()
                return Result.ok(grid_topology_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(_concurrent_conflict("GridTopology", topology.service_point_code))
        except ForeignKeyViolationError:
            return Result.fail(_invalid_lineage_ref("GridTopology", topology.service_point_code))
