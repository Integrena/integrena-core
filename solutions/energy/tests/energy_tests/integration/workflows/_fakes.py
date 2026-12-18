"""Shared protocol-compliant in-memory fakes for Energy Solution unit & workflow tests."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import UTC, datetime

from delivery_ledger import (
    DeliveryLedgerIdPrefix,
    DeliveryReceipt,
    DeliveryTransport,
)
from energy.entities.models import (
    Consumer,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionSlice,
    ExtractionSliceStatus,
    GridTopology,
    HesVendor,
    MeterAsset,
    MeterAssetVeeSnapshot,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterHesBinding,
    MeterLifecycleStatus,
    MeterTopologySnapshot,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from energy.workflows.gateways.ports import (
    BatchDeliveryMetadata,
    DeviceControlCommand,
    ErpSyncResult,
    HesDispatchAck,
    HesSliceDispatchSpec,
    OutageAlertReceipt,
)
from entity_map import GlobalEntityMapEntry
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    generate_id,
)
from storage import (
    CompressionCodec,
    ObjectNotFoundError,
    StorageLayer,
)


def make_meter_asset(
    serial: str,
    vendor: HesVendor = HesVendor.LANDIS_GYR,
    endpoint: str = "lg-default",
    *,
    feeder_id: str | None = "FDR-10",
    transformer_id: str | None = "TX-10",
    service_point_id: str | None = "SP-10",
) -> MeterAsset:
    _ = (vendor, endpoint, feeder_id, transformer_id)
    return MeterAsset(
        id=generate_id(EnergyIdPrefix.METER_ASSET),
        meter_serial=serial,
        service_point_code=service_point_id,
        manufacturer="Landis+Gyr",
        model_code="E650",
        iana_timezone="America/New_York",
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        effective_from_utc=datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
    )


class InMemoryMeterAssetRepo:
    def __init__(
        self,
        assets: Sequence[MeterAsset] = (),
        *,
        bindings: Sequence[MeterHesBinding] = (),
        topologies: Sequence[GridTopology] = (),
    ) -> None:
        self._assets: dict[str, MeterAsset] = {a.meter_serial: a for a in assets}
        self._bindings: dict[str, MeterHesBinding] = {b.meter_serial: b for b in bindings}
        self._topologies: dict[str, GridTopology] = {t.service_point_code: t for t in topologies}
        self.batch_lookup_calls: int = 0

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
        return self._assets.get(meter_serial)

    async def get_current_by_serials(self, meter_serials: Sequence[str]) -> dict[str, MeterAsset]:
        self.batch_lookup_calls += 1
        return {serial: self._assets[serial] for serial in meter_serials if serial in self._assets}

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        _ = at_utc
        return self._assets.get(meter_serial)

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        existing = self._assets.get(asset.meter_serial)
        if existing is not None and existing.has_same_business_state(asset):
            return Result.ok(existing)
        self._assets[asset.meter_serial] = asset
        return Result.ok(asset)

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]:
        out: list[MeterAssetVeeSnapshot] = []
        for serial in meter_serials:
            asset = self._assets.get(serial)
            if asset is None:
                continue
            topo = (
                self._topologies.get(asset.service_point_code) if asset.service_point_code else None
            )
            out.append(
                MeterAssetVeeSnapshot(
                    meter_serial=asset.meter_serial,
                    effective_from_utc=asset.effective_from_utc,
                    effective_to_utc=asset.effective_to_utc,
                    iana_timezone=asset.iana_timezone,
                    multiplier=asset.multiplier,
                    register_digits=asset.register_digits,
                    is_solar_bidirectional=asset.is_solar_bidirectional,
                    service_point_code=asset.service_point_code,
                    feeder_id=topo.feeder_id if topo else None,
                    transformer_id=topo.transformer_id if topo else None,
                )
            )
        return tuple(out)

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> dict[str, MeterTopologySnapshot]:
        self.batch_lookup_calls += 1
        found: dict[str, MeterTopologySnapshot] = {}
        for serial in meter_serials:
            asset = self._assets.get(serial)
            if asset is None:
                continue
            topo = (
                self._topologies.get(asset.service_point_code) if asset.service_point_code else None
            )
            found[serial] = MeterTopologySnapshot(
                meter_serial=serial,
                service_point_code=asset.service_point_code,
                feeder_id=topo.feeder_id if topo else None,
                transformer_id=topo.transformer_id if topo else None,
            )
        return found


class InMemoryMeterHesBindingRepo:
    def __init__(self, bindings: Sequence[MeterHesBinding] = ()) -> None:
        self._by_serial: dict[str, MeterHesBinding] = {b.meter_serial: b for b in bindings}
        self.batch_lookup_calls: int = 0

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None:
        return self._by_serial.get(meter_serial.strip())

    async def get_by_serials(self, meter_serials: Sequence[str]) -> dict[str, MeterHesBinding]:
        self.batch_lookup_calls += 1
        return {s: self._by_serial[s] for s in meter_serials if s in self._by_serial}

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]:
        _ = (limit, after_id)
        return [
            b
            for b in self._by_serial.values()
            if b.hes_vendor == hes_vendor
            and (hes_endpoint_key is None or b.hes_endpoint_key == hes_endpoint_key)
        ]

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]:
        self._by_serial[binding.meter_serial] = binding
        return Result.ok(binding)


class InMemoryConsumerRepo:
    def __init__(self, consumers: Sequence[Consumer] = ()) -> None:
        self._by_id: dict[str, Consumer] = {c.id: c for c in consumers}
        self._by_account: dict[str, Consumer] = {c.account_number: c for c in consumers}

    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        return self._by_id.get(consumer_id)

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        return self._by_account.get(account_number.strip())

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]:
        return {
            a.strip(): self._by_account[a.strip()]
            for a in account_numbers
            if a.strip() in self._by_account
        }

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        self._by_id[consumer.id] = consumer
        self._by_account[consumer.account_number] = consumer
        return Result.ok(consumer)


class InMemoryPremiseRepo:
    def __init__(self, premises: Sequence[Premise] = ()) -> None:
        self._by_id: dict[str, Premise] = {p.id: p for p in premises}
        self._by_code: dict[str, Premise] = {p.premise_code: p for p in premises}

    async def get_by_id(self, premise_id: str) -> Premise | None:
        return self._by_id.get(premise_id)

    async def get_by_code(self, premise_code: str) -> Premise | None:
        return self._by_code.get(premise_code.strip())

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]:
        self._by_id[premise.id] = premise
        self._by_code[premise.premise_code] = premise
        return Result.ok(premise)


class InMemoryServicePointRepo:
    def __init__(self, service_points: Sequence[ServicePoint] = ()) -> None:
        self._by_id: dict[str, ServicePoint] = {s.id: s for s in service_points}
        self._by_code: dict[str, ServicePoint] = {s.service_point_code: s for s in service_points}

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        return self._by_id.get(service_point_id)

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        return self._by_code.get(service_point_code.strip())

    async def get_by_codes(self, service_point_codes: Sequence[str]) -> Mapping[str, ServicePoint]:
        return {
            c.strip(): self._by_code[c.strip()]
            for c in service_point_codes
            if c.strip() in self._by_code
        }

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        self._by_id[service_point.id] = service_point
        self._by_code[service_point.service_point_code] = service_point
        return Result.ok(service_point)


class InMemoryGridTopologyRepo:
    def __init__(self, topologies: Sequence[GridTopology] = ()) -> None:
        self._by_sp: dict[str, GridTopology] = {t.service_point_code: t for t in topologies}

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
        return self._by_sp.get(service_point_code.strip())

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]:
        self._by_sp[topology.service_point_code] = topology
        return Result.ok(topology)


class InMemoryExtractionJobRepo:
    def __init__(self) -> None:
        self.jobs: dict[str, ExtractionJob] = {}
        self.slices: dict[str, ExtractionSlice] = {}

    async def save_job(self, job: ExtractionJob) -> Result[ExtractionJob, DomainError]:
        self.jobs[job.id] = job
        return Result.ok(job)

    async def get_job_by_id(self, job_id: str) -> ExtractionJob | None:
        return self.jobs.get(job_id)

    async def get_job_by_correlation_id(self, correlation_id: str) -> ExtractionJob | None:
        return next((j for j in self.jobs.values() if j.correlation_id == correlation_id), None)

    async def save_slices(
        self, slices: Sequence[ExtractionSlice]
    ) -> Result[tuple[ExtractionSlice, ...], DomainError]:
        for slc in slices:
            self.slices[slc.id] = slc
        return Result.ok(tuple(slices))

    async def list_slices_by_job_id(self, job_id: str) -> Sequence[ExtractionSlice]:
        return [
            slc
            for slc in sorted(
                self.slices.values(),
                key=lambda s: (s.hes_vendor, s.hes_endpoint_key, s.slice_start_utc, s.id),
            )
            if slc.job_id == job_id
        ]

    async def get_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
        return self.slices.get(slice_id)

    async def update_slice_status(
        self,
        *,
        slice_id: str,
        status: ExtractionSliceStatus,
        batch_manifest_id: str | None = None,
        error_code: str | None = None,
        error_detail: str | None = None,
        updated_at_utc: datetime | None = None,
    ) -> Result[ExtractionSlice, DomainError]:
        existing = self.slices.get(slice_id)
        if existing is None:
            return Result.fail(
                NotFoundError(code="EXTRACTION_SLICE_NOT_FOUND", message=f"Missing {slice_id}")
            )
        if (
            existing.status is ExtractionSliceStatus.DELIVERED
            and status is not ExtractionSliceStatus.DELIVERED
        ):
            return Result.fail(
                ConflictError(
                    code="INVALID_EXTRACTION_SLICE_TRANSITION",
                    message="Cannot transition DELIVERED slice.",
                    remediation_hint="DELIVERED slices are immutable.",
                )
            )
        updated = ExtractionSlice(
            id=existing.id,
            job_id=existing.job_id,
            hes_vendor=existing.hes_vendor,
            hes_endpoint_key=existing.hes_endpoint_key,
            slice_start_utc=existing.slice_start_utc,
            slice_end_utc=existing.slice_end_utc,
            meter_count=existing.meter_count,
            status=status,
            batch_manifest_id=batch_manifest_id or existing.batch_manifest_id,
            last_error_code=error_code or existing.last_error_code,
            last_error_detail=error_detail or existing.last_error_detail,
            dispatched_at_utc=(
                updated_at_utc
                if status is ExtractionSliceStatus.DISPATCHED
                else existing.dispatched_at_utc
            ),
            completed_at_utc=(
                updated_at_utc
                if status in (ExtractionSliceStatus.DELIVERED, ExtractionSliceStatus.FAILED)
                else existing.completed_at_utc
            ),
        )
        self.slices[slice_id] = updated
        return Result.ok(updated)

    async def find_open_slices_for_window(
        self,
        *,
        hes_vendor: str,
        hes_endpoint_key: str,
        window_start_utc: datetime,
        window_end_utc: datetime,
        limit: int = 500,
    ) -> Sequence[ExtractionSlice]:
        matches = [
            slc
            for slc in self.slices.values()
            if slc.hes_vendor == hes_vendor.lower()
            and slc.hes_endpoint_key == hes_endpoint_key
            and slc.status in (ExtractionSliceStatus.PENDING, ExtractionSliceStatus.DISPATCHED)
            and (
                (slc.slice_start_utc < window_end_utc and slc.slice_end_utc > window_start_utc)
                if (window_start_utc < window_end_utc and slc.slice_start_utc < slc.slice_end_utc)
                else (
                    slc.slice_start_utc <= window_end_utc and slc.slice_end_utc >= window_start_utc
                )
            )
        ]
        return matches[:limit]


class FakeHesConnector:
    def __init__(self, vendor: str, *, fail_error: DomainError | None = None) -> None:
        self._vendor = vendor
        self._fail_error = fail_error
        self.dispatched: list[HesSliceDispatchSpec] = []

    @property
    def vendor_key(self) -> str:
        return self._vendor

    async def dispatch_interval_extract(
        self, slice_spec: HesSliceDispatchSpec
    ) -> Result[HesDispatchAck, DomainError]:
        if self._fail_error is not None:
            return Result.fail(self._fail_error)
        self.dispatched.append(slice_spec)
        return Result.ok(
            HesDispatchAck(
                vendor_key=self._vendor,
                external_request_id=f"ext-{self._vendor}-{slice_spec.slice_id}",
                accepted_at_utc=datetime.now(UTC),
                http_status_code=202,
                delivery_ledger_id=generate_id(DeliveryLedgerIdPrefix.DELIVERY_LEDGER),
            )
        )

    async def send_device_command(
        self, command: DeviceControlCommand
    ) -> Result[HesDispatchAck, DomainError]:
        _ = command
        return Result.fail(ValidationError(code="UNSUPPORTED", message="Not used"))


class InMemoryObjectStorage:
    def __init__(self, blobs: dict[str, bytes] | None = None) -> None:
        self.blobs: dict[str, bytes] = dict(blobs or {})

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        data = self.blobs.get(uri)
        if data is None:
            return Result.fail(
                ObjectNotFoundError(code="OBJECT_NOT_FOUND", message=f"Missing {uri}")
            )
        return Result.ok(data)

    async def get_byte_range(
        self, uri: str, *, offset: int, length: int
    ) -> Result[bytes, DomainError]:
        res = await self.get_bytes(uri)
        if res.is_err:
            return res
        return Result.ok(res.unwrap()[offset : offset + length])

    async def open_read_stream(self, uri: str) -> Result[AsyncIterator[bytes], DomainError]:
        res = await self.get_bytes(uri)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        payload = res.unwrap()

        async def _gen() -> AsyncIterator[bytes]:
            yield payload

        return Result.ok(_gen())

    async def put_bytes(
        self, uri: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> Result[str, DomainError]:
        _ = content_type
        self.blobs[uri] = data
        return Result.ok(uri)

    async def put_partitioned(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        data: bytes,
        extension: str = "raw",
        compression: CompressionCodec = CompressionCodec.NONE,
        content_type: str = "application/octet-stream",
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        _ = (compression, content_type, partition_date_utc)
        uri = f"{layer.value}/{stream_name}/{batch_id}.{extension}"
        self.blobs[uri] = data
        return Result.ok(uri)

    async def delete(self, uri: str) -> Result[bool, DomainError]:
        return Result.ok(self.blobs.pop(uri, None) is not None)

    async def exists(self, uri: str) -> Result[bool, DomainError]:
        return Result.ok(uri in self.blobs)

    async def iter_keys(
        self, prefix: str, *, limit: int = 10_000
    ) -> Result[tuple[str, ...], DomainError]:
        return Result.ok(tuple(k for k in self.blobs if k.startswith(prefix))[:limit])

    def build_partitioned_key(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        extension: str = "raw",
        compression: CompressionCodec = CompressionCodec.NONE,
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        _ = (compression, partition_date_utc)
        return Result.ok(f"{layer.value}/{stream_name}/{batch_id}.{extension}")


class FakeMdmEgress:
    def __init__(
        self,
        target_system: str = "oracle_mdm",
        *,
        fail_batch_ids: set[str] | None = None,
    ) -> None:
        self._target_system = target_system
        self.deliveries: list[tuple[str, BatchDeliveryMetadata, bytes]] = []
        self.fail_batch_ids: set[str] = set(fail_batch_ids or ())

    @property
    def target_system(self) -> str:
        return self._target_system

    async def deliver_silver_batch(
        self,
        *,
        payload_bytes: bytes,
        idempotency_key: str,
        metadata: BatchDeliveryMetadata,
    ) -> Result[DeliveryReceipt, DomainError]:
        if metadata.batch_id in self.fail_batch_ids:
            return Result.fail(
                ValidationError(
                    code="MDM_SCHEMA_REJECTED",
                    message=f"MDM rejected batch {metadata.batch_id}",
                )
            )
        self.deliveries.append((idempotency_key, metadata, payload_bytes))
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id=generate_id(DeliveryLedgerIdPrefix.DELIVERY_LEDGER),
                idempotency_key=idempotency_key,
                target_system=self.target_system,
                transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
                external_ack_id=f"mdm-ack-{metadata.batch_id}",
                http_status_code=200,
            )
        )


class InMemoryMeterEventRepo:
    def __init__(self, *, fail_upsert: bool = False, fail_confirm: bool = False) -> None:
        self.records: dict[str, MeterEvent] = {}
        self.fail_upsert = fail_upsert
        self.fail_confirm = fail_confirm

    async def get_by_external_id(self, external_event_id: str) -> MeterEvent | None:
        return self.records.get(external_event_id)

    async def list_open_event_meter_serials(
        self,
        meter_serials: Sequence[str],
        *,
        event_category: MeterEventCategory | None = None,
    ) -> frozenset[str]:
        targets = {s.strip() for s in meter_serials if s.strip()}
        if not targets:
            return frozenset()
        return frozenset(
            rec.meter_serial
            for rec in self.records.values()
            if rec.meter_serial in targets
            and (event_category is None or rec.event_category is event_category)
            and rec.status
            in (MeterEventStatus.OPEN, MeterEventStatus.ESCALATING, MeterEventStatus.ESCALATED)
        )

    async def bulk_upsert(
        self, records: Sequence[MeterEvent]
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        if self.fail_upsert:
            return Result.fail(TransientError(code="DB_UNAVAILABLE", message="PG connection lost"))
        severity_rank = {
            MeterEventSeverity.SINGLE_METER: 1,
            MeterEventSeverity.TRANSFORMER: 2,
            MeterEventSeverity.FEEDER: 3,
        }
        deduped: dict[str, MeterEvent] = {}
        for rec in records:
            existing = self.records.get(rec.external_event_id)
            if existing is None:
                self.records[rec.external_event_id] = rec
                deduped[rec.external_event_id] = rec
                continue
            if (
                existing.event_category is not rec.event_category
                or existing.meter_serial != rec.meter_serial
                or existing.hes_vendor != rec.hes_vendor
            ):
                return Result.fail(
                    ConflictError(
                        code="METER_EVENT_IDENTITY_CONFLICT",
                        message=f"Conflicting identity for '{rec.external_event_id}'.",
                    )
                )
            if existing.status is MeterEventStatus.RESOLVED:
                deduped[rec.external_event_id] = existing
                continue
            merged_details = (
                {**existing.details_json, **rec.details_json}
                if existing.details_json is not None and rec.details_json is not None
                else (rec.details_json if rec.details_json is not None else existing.details_json)
            )
            higher_sev = (
                rec.severity
                if severity_rank[rec.severity] > severity_rank[existing.severity]
                else existing.severity
            )
            merged = MeterEvent(
                id=existing.id,
                external_event_id=existing.external_event_id,
                meter_serial=existing.meter_serial,
                hes_vendor=existing.hes_vendor,
                event_category=existing.event_category,
                event_type_code=rec.event_type_code or existing.event_type_code,
                severity=higher_sev,
                status=existing.status,
                detected_at_utc=min(existing.detected_at_utc, rec.detected_at_utc),
                service_point_id=rec.service_point_id or existing.service_point_id,
                transformer_id=rec.transformer_id or existing.transformer_id,
                feeder_id=rec.feeder_id or existing.feeder_id,
                details_json=merged_details,
                escalation_group_workflow_id=existing.escalation_group_workflow_id,
                escalation_lease_expires_at_utc=existing.escalation_lease_expires_at_utc,
                escalated_at_utc=existing.escalated_at_utc,
                resolved_at_utc=existing.resolved_at_utc,
            )
            self.records[rec.external_event_id] = merged
            deduped[rec.external_event_id] = merged
        return Result.ok(tuple(deduped.values()))

    async def claim_overdue_open_events(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        event_category: MeterEventCategory | None = None,
        limit: int = 500,
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        claimed: list[MeterEvent] = []
        for ext_id, rec in sorted(
            self.records.items(), key=lambda kv: (kv[1].detected_at_utc, kv[1].id)
        ):
            if len(claimed) >= limit:
                break
            if event_category is not None and rec.event_category is not event_category:
                continue
            is_open_due = (
                rec.status is MeterEventStatus.OPEN and rec.detected_at_utc <= older_than_utc
            )
            is_expired_lease = (
                rec.status is MeterEventStatus.ESCALATING
                and rec.detected_at_utc <= older_than_utc
                and rec.escalation_lease_expires_at_utc is not None
                and rec.escalation_lease_expires_at_utc <= now_utc
            )
            if is_open_due or is_expired_lease:
                updated = MeterEvent(
                    id=rec.id,
                    external_event_id=rec.external_event_id,
                    meter_serial=rec.meter_serial,
                    hes_vendor=rec.hes_vendor,
                    event_category=rec.event_category,
                    event_type_code=rec.event_type_code,
                    severity=rec.severity,
                    status=MeterEventStatus.ESCALATING,
                    detected_at_utc=rec.detected_at_utc,
                    service_point_id=rec.service_point_id,
                    transformer_id=rec.transformer_id,
                    feeder_id=rec.feeder_id,
                    details_json=rec.details_json,
                    escalation_group_workflow_id=escalation_workflow_id,
                    escalation_lease_expires_at_utc=lease_expires_at_utc,
                )
                self.records[ext_id] = updated
                claimed.append(updated)
        return Result.ok(tuple(claimed))

    async def confirm_escalated(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        if self.fail_confirm:
            return Result.fail(TransientError(code="DB_UNAVAILABLE", message="Confirm failed"))
        id_set = set(event_ids)
        count = 0
        for ext_id, rec in list(self.records.items()):
            if (
                rec.id in id_set
                and rec.status is MeterEventStatus.ESCALATING
                and rec.escalation_group_workflow_id == escalation_workflow_id
            ):
                self.records[ext_id] = MeterEvent(
                    id=rec.id,
                    external_event_id=rec.external_event_id,
                    meter_serial=rec.meter_serial,
                    hes_vendor=rec.hes_vendor,
                    event_category=rec.event_category,
                    event_type_code=rec.event_type_code,
                    severity=rec.severity,
                    status=MeterEventStatus.ESCALATED,
                    detected_at_utc=rec.detected_at_utc,
                    service_point_id=rec.service_point_id,
                    transformer_id=rec.transformer_id,
                    feeder_id=rec.feeder_id,
                    details_json=rec.details_json,
                    escalation_group_workflow_id=escalation_workflow_id,
                    escalation_lease_expires_at_utc=None,
                    escalated_at_utc=max(rec.detected_at_utc, escalated_at_utc),
                )
                count += 1
        return Result.ok(count)

    async def release_escalation_claim(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]:
        id_set = set(event_ids)
        count = 0
        for ext_id, rec in list(self.records.items()):
            if (
                rec.id in id_set
                and rec.status is MeterEventStatus.ESCALATING
                and rec.escalation_group_workflow_id == escalation_workflow_id
            ):
                self.records[ext_id] = MeterEvent(
                    id=rec.id,
                    external_event_id=rec.external_event_id,
                    meter_serial=rec.meter_serial,
                    hes_vendor=rec.hes_vendor,
                    event_category=rec.event_category,
                    event_type_code=rec.event_type_code,
                    severity=rec.severity,
                    status=MeterEventStatus.OPEN,
                    detected_at_utc=rec.detected_at_utc,
                    service_point_id=rec.service_point_id,
                    transformer_id=rec.transformer_id,
                    feeder_id=rec.feeder_id,
                    details_json=rec.details_json,
                    escalation_group_workflow_id=None,
                    escalation_lease_expires_at_utc=None,
                    escalated_at_utc=None,
                )
                count += 1
        return Result.ok(count)

    async def mark_resolved(
        self, *, external_event_id: str, resolved_at_utc: datetime
    ) -> Result[MeterEvent, DomainError]:
        rec = self.records.get(external_event_id)
        if rec is None:
            return Result.fail(NotFoundError(code="METER_EVENT_NOT_FOUND", message="Not found"))
        if rec.status is MeterEventStatus.RESOLVED:
            return Result.ok(rec)
        updated = MeterEvent(
            id=rec.id,
            external_event_id=rec.external_event_id,
            meter_serial=rec.meter_serial,
            hes_vendor=rec.hes_vendor,
            event_category=rec.event_category,
            event_type_code=rec.event_type_code,
            severity=rec.severity,
            status=MeterEventStatus.RESOLVED,
            detected_at_utc=rec.detected_at_utc,
            service_point_id=rec.service_point_id,
            transformer_id=rec.transformer_id,
            feeder_id=rec.feeder_id,
            details_json=rec.details_json,
            escalation_group_workflow_id=(
                None if rec.escalated_at_utc is None else rec.escalation_group_workflow_id
            ),
            escalated_at_utc=rec.escalated_at_utc,
            resolved_at_utc=resolved_at_utc,
        )
        self.records[external_event_id] = updated
        return Result.ok(updated)


class FakeOmsPublisher:
    def __init__(
        self,
        *,
        fail_publish: bool = False,
        fail_after_n_calls: int | None = None,
    ) -> None:
        self.fail_publish = fail_publish
        self.fail_after_n_calls = fail_after_n_calls
        self.call_count = 0
        self.published: list[tuple[str, str | None, tuple[MeterEvent, ...]]] = []

    @property
    def target_system(self) -> str:
        return "oms"

    async def publish_outages(
        self,
        outages: tuple[MeterEvent, ...],
        *,
        idempotency_key: str,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        _ = correlation_id
        self.call_count += 1
        if self.fail_publish or (
            self.fail_after_n_calls is not None and self.call_count > self.fail_after_n_calls
        ):
            return Result.fail(TransientError(code="OMS_UNAVAILABLE", message="OMS timeout"))
        self.published.append((idempotency_key, cluster_ref_id, outages))
        return Result.ok(
            OutageAlertReceipt(
                delivery_ledger_id=generate_id(DeliveryLedgerIdPrefix.DELIVERY_LEDGER),
                idempotency_key=idempotency_key,
                target_system="oms",
                published_count=len(outages),
                external_ack_id=f"oms-ack-{len(self.published)}",
            )
        )


class InMemoryGemRepo:
    def __init__(self, entries: Sequence[GlobalEntityMapEntry] = ()) -> None:
        self._entries = list(entries)

    async def resolve_canonical_id(
        self, *, entity_type: str, external_system: str, external_id: str
    ) -> GlobalEntityMapEntry | None:
        clean_type = str(entity_type).strip().upper()
        return next(
            (
                e
                for e in self._entries
                if e.entity_type == clean_type
                and e.external_system == external_system
                and e.external_id == external_id
            ),
            None,
        )

    async def resolve_external_id(
        self, *, entity_type: str, canonical_id: str, external_system: str
    ) -> GlobalEntityMapEntry | None:
        clean_type = str(entity_type).strip().upper()
        return next(
            (
                e
                for e in self._entries
                if e.entity_type == clean_type
                and e.canonical_id == canonical_id
                and e.external_system == external_system
            ),
            None,
        )

    async def list_for_canonical(
        self, *, entity_type: str, canonical_id: str
    ) -> Sequence[GlobalEntityMapEntry]:
        clean_type = str(entity_type).strip().upper()
        return [
            e
            for e in self._entries
            if e.entity_type == clean_type and e.canonical_id == canonical_id
        ]

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        self._entries.append(entry)
        return Result.ok(entry)

    async def reassign_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        _ = (entity_type, canonical_id, external_system, new_external_id, updated_at_utc)
        return Result.fail(ValidationError(code="UNSUPPORTED", message="Not used"))


class InMemoryServiceOrderRepo:
    def __init__(self, orders: Sequence[ServiceOrder] = ()) -> None:
        self._orders = {o.id: o for o in orders}

    async def get_by_id(self, order_id: str) -> ServiceOrder | None:
        return self._orders.get(order_id)

    async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None:
        return next(
            (o for o in self._orders.values() if o.external_order_id == external_order_id), None
        )

    async def upsert(self, order: ServiceOrder) -> Result[ServiceOrder, DomainError]:
        self._orders[order.id] = order
        return Result.ok(order)


class InMemoryWorkOrderRepo:
    def __init__(self, orders: Sequence[WorkOrder] = ()) -> None:
        self._orders = {o.id: o for o in orders}

    async def get_by_id(self, work_order_id: str) -> WorkOrder | None:
        return self._orders.get(work_order_id)

    async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None:
        return next(
            (
                o
                for o in self._orders.values()
                if o.external_work_order_id == external_work_order_id
            ),
            None,
        )

    async def upsert(self, order: WorkOrder) -> Result[WorkOrder, DomainError]:
        self._orders[order.id] = order
        return Result.ok(order)


class FakeErpConnector:
    def __init__(
        self,
        *,
        target_system: str = "sap_isu",
        fail_error: DomainError | None = None,
    ) -> None:
        self._target_system = target_system
        self._fail_error = fail_error
        self.synced_calls: list[tuple[str, str, str | None]] = []

    @property
    def target_system(self) -> str:
        return self._target_system

    def _ok(self, key: str, ext_id: str) -> Result[ErpSyncResult, DomainError]:
        if self._fail_error is not None:
            return Result.fail(self._fail_error)
        return Result.ok(
            ErpSyncResult(
                delivery_receipt=DeliveryReceipt(
                    delivery_ledger_id=generate_id(DeliveryLedgerIdPrefix.DELIVERY_LEDGER),
                    idempotency_key=key,
                    target_system=self._target_system,
                    transport=DeliveryTransport.REST,
                    external_ack_id=ext_id,
                    http_status_code=200,
                ),
                external_entity_id=ext_id,
                payload_sha256="a" * 64,
                skipped_unchanged=False,
            )
        )

    async def sync_service_order(
        self,
        order: ServiceOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        self.synced_calls.append(("SERVICE_ORDER", order.id, external_service_point_id))
        return self._ok(idempotency_key, f"SAP-SO-{order.id}")

    async def sync_work_order(
        self,
        order: WorkOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        self.synced_calls.append(("WORK_ORDER", order.id, external_service_point_id))
        return self._ok(idempotency_key, f"SAP-WO-{order.id}")

    async def sync_meter_asset(
        self,
        asset: MeterAsset,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
        correlation_id: str | None = None,
        hes_binding: MeterHesBinding | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        _ = (correlation_id, hes_binding)
        self.synced_calls.append(("METER_ASSET", asset.meter_serial, external_service_point_id))
        return self._ok(idempotency_key, f"SAP-MTR-{asset.meter_serial}")
