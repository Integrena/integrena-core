"""Shared PostgreSQL test data builders and cleanup helpers for API adapter tests."""

from __future__ import annotations

import hashlib
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import text

from database import DatabaseProvider
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryTransport,
    SqlAlchemyDeliveryLedgerRepository,
)
from energy_canonical import (
    BatchManifest,
    DeliveryMode,
    DeliverySourceRefType,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    InboundMeterEvent,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterLifecycleStatus,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)
from energy_store import (
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyExtractionJobRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyMeterEventRepository,
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyWorkOrderRepository,
)
from seedwork import generate_id

DEFAULT_PG_URL = "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena"


def create_pg_db_provider() -> DatabaseProvider:
    """Create a DatabaseProvider configured from INTEGRENA_DATABASE_URL."""
    url = os.environ.get("INTEGRENA_DATABASE_URL", DEFAULT_PG_URL)
    return DatabaseProvider.from_url(url)


@dataclass(frozen=True, slots=True)
class OpsStoreSeedData:
    """Deterministic operational dataset seeded into PostgreSQL for ops store tests."""

    tag: str
    now: datetime
    corr_id: str
    meter_serial: str
    sp_id: str
    batch_id: str
    sha: str
    meter: MeterAsset
    batch: BatchManifest
    job: ExtractionJob
    slc: ExtractionSlice
    dlv: DeliveryLedgerEntry
    meter_event: MeterEvent
    meter_event_peer: MeterEvent
    unmapped_event: MeterEvent
    unmapped_cluster_dlv: DeliveryLedgerEntry
    oms_dlv: DeliveryLedgerEntry
    so: ServiceOrder
    wo: WorkOrder


def build_ops_store_seed_data() -> OpsStoreSeedData:
    """Construct an isolated set of linked operational entities for PG ops store tests."""
    tag = generate_id(EnergyIdPrefix.BATCH_MANIFEST)[-10:]
    now = datetime.now(UTC)
    corr_id = f"corr-ops-{tag}"
    meter_serial = f"MTR-OPS-{tag}"
    sp_id = f"SP-OPS-{tag}"
    batch_id = generate_id(EnergyIdPrefix.BATCH_MANIFEST)
    sha = hashlib.sha256(f"bronze-{tag}".encode()).hexdigest()

    meter = MeterAsset(
        id=generate_id(EnergyIdPrefix.METER_ASSET),
        meter_serial=meter_serial,
        service_point_code=sp_id,
        manufacturer="Landis+Gyr",
        model_code="E650",
        iana_timezone="UTC",
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        effective_from_utc=now,
    )
    batch = BatchManifest.received(
        batch_id=batch_id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-ops",
        bronze_uri=f"bronze/landis_gyr/{batch_id}.xml",
        bronze_sha256=sha,
        bronze_bytes=64,
        raw_row_count=10,
        received_at_utc=now,
        correlation_id=corr_id,
    ).unwrap()
    job = ExtractionJob(
        id=generate_id(EnergyIdPrefix.EXTRACTION_JOB),
        correlation_id=corr_id,
        temporal_workflow_id=f"mdm-extract:{corr_id}",
        requested_by_system="oracle_mdm",
        range_start_utc=now - timedelta(hours=2),
        range_end_utc=now,
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=1,
        completed_slices=0,
        failed_slices=0,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=now,
    )
    slc = ExtractionSlice(
        id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-ops",
        slice_start_utc=now - timedelta(hours=2),
        slice_end_utc=now,
        meter_count=10,
        status=ExtractionSliceStatus.PENDING,
        batch_manifest_id=batch.id,
    )
    dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key=f"idem-ops-dlv-{tag}",
        target_system="oracle_mdm",
        transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id=batch.id,
        payload_sha256=sha,
        outbound_payload_uri=f"silver/landis_gyr/{batch_id}.parquet",
        record_count=10,
        correlation_id=corr_id,
        created_at_utc=now,
    ).unwrap()
    meter_event = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id=f"ext-mev-{tag}",
            meter_serial=meter_serial,
            hes_vendor="landis_gyr",
            service_point_id=sp_id,
            feeder_id=f"FDR-{tag}",
            transformer_id=f"TX-{tag}",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.TRANSFORMER,
            detected_at_utc=now,
        )
    ).unwrap()
    meter_event_peer = MeterEvent.create(
        external_event_id=f"ext-mev-peer-{tag}",
        meter_serial=f"MTR-PEER-{tag}",
        hes_vendor="landis_gyr",
        feeder_id=f"FDR-{tag}",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.FEEDER,
        detected_at_utc=now,
    ).unwrap()
    unmapped_event = MeterEvent.create(
        external_event_id=f"ext-mev-unmapped-{tag}",
        meter_serial=f"MTR-UNMAPPED-{tag}",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        detected_at_utc=now,
    ).unwrap()
    unmapped_cluster_dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key=f"idem-ops-unmapped-{tag}",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id=f"cluster:unmapped:1:{tag[:8]}",
        payload_sha256=sha,
        request_payload_json={
            "clusterRefId": f"cluster:unmapped:1:{tag[:8]}",
            "count": 1,
            "outages": [
                {
                    "outageId": unmapped_event.id,
                    "externalOutageId": unmapped_event.external_event_id,
                    "meterSerial": unmapped_event.meter_serial,
                }
            ],
        },
        record_count=1,
        correlation_id=f"batch-unmapped-{tag}",
        created_at_utc=now,
    ).unwrap()
    oms_dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key=f"idem-ops-oms-{tag}",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id=f"FDR-{tag}",
        payload_sha256=sha,
        request_payload_json={
            "clusterRefId": f"FDR-{tag}",
            "count": 1,
            "outages": [
                {
                    "outageId": meter_event.id,
                    "externalOutageId": meter_event.external_event_id,
                    "meterSerial": meter_serial,
                }
            ],
        },
        record_count=1,
        correlation_id=f"batch-{tag}",
        created_at_utc=now,
    ).unwrap()
    so = ServiceOrder.create(
        external_order_id=f"CIS-SO-{tag}",
        service_point_id=sp_id,
        order_type=ServiceOrderType.REMOTE_CONNECT,
        status=ServiceOrderStatus.DISPATCHED,
        requested_at_utc=now,
        meter_serial=meter_serial,
        correlation_id=corr_id,
    ).unwrap()
    wo = WorkOrder.create(
        external_work_order_id=f"SAP-WO-{tag}",
        service_point_id=sp_id,
        work_type="METER_INSPECTION",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.URGENT,
        created_at_utc=now,
        meter_serial=meter_serial,
        correlation_id=corr_id,
    ).unwrap()

    return OpsStoreSeedData(
        tag=tag,
        now=now,
        corr_id=corr_id,
        meter_serial=meter_serial,
        sp_id=sp_id,
        batch_id=batch_id,
        sha=sha,
        meter=meter,
        batch=batch,
        job=job,
        slc=slc,
        dlv=dlv,
        meter_event=meter_event,
        meter_event_peer=meter_event_peer,
        unmapped_event=unmapped_event,
        unmapped_cluster_dlv=unmapped_cluster_dlv,
        oms_dlv=oms_dlv,
        so=so,
        wo=wo,
    )


@asynccontextmanager
async def seeded_ops_store_data(db_provider: DatabaseProvider) -> AsyncIterator[OpsStoreSeedData]:
    """Seed linked operational records in PostgreSQL and clean them up unconditionally."""
    seed = build_ops_store_seed_data()
    try:
        async with db_provider.session() as seed_session:
            assert (
                await SqlAlchemyMeterAssetRepository(seed_session).upsert_scd2(seed.meter)
            ).is_ok
            assert (await SqlAlchemyBatchManifestRepository(seed_session).save(seed.batch)).is_ok
            ext_repo = SqlAlchemyExtractionJobRepository(seed_session)
            assert (await ext_repo.save_job(seed.job)).is_ok
            assert (await ext_repo.save_slices((seed.slc,))).is_ok
            dlv_repo = SqlAlchemyDeliveryLedgerRepository(seed_session)
            assert (await dlv_repo.claim_in_flight(seed.dlv, now_utc=seed.now)).is_ok
            assert (await dlv_repo.claim_in_flight(seed.oms_dlv, now_utc=seed.now)).is_ok
            assert (
                await dlv_repo.claim_in_flight(seed.unmapped_cluster_dlv, now_utc=seed.now)
            ).is_ok
            assert (
                await SqlAlchemyMeterEventRepository(seed_session).bulk_upsert(
                    [seed.meter_event, seed.meter_event_peer, seed.unmapped_event]
                )
            ).is_ok
            assert (await SqlAlchemyServiceOrderRepository(seed_session).upsert(seed.so)).is_ok
            assert (await SqlAlchemyWorkOrderRepository(seed_session).upsert(seed.wo)).is_ok
            await seed_session.commit()
        yield seed
    finally:
        async with db_provider.session() as cleanup:
            await cleanup.execute(
                text("DELETE FROM delivery_ledger WHERE id = :id"), {"id": seed.dlv.id}
            )
            await cleanup.execute(
                text("DELETE FROM delivery_ledger WHERE id = :id"), {"id": seed.oms_dlv.id}
            )
            await cleanup.execute(
                text("DELETE FROM delivery_ledger WHERE id = :id"),
                {"id": seed.unmapped_cluster_dlv.id},
            )
            await cleanup.execute(
                text("DELETE FROM extraction_slices WHERE id = :id"), {"id": seed.slc.id}
            )
            await cleanup.execute(
                text("DELETE FROM extraction_jobs WHERE id = :id"), {"id": seed.job.id}
            )
            await cleanup.execute(
                text("DELETE FROM meter_events WHERE id IN (:id1, :id2, :id3)"),
                {
                    "id1": seed.meter_event.id,
                    "id2": seed.meter_event_peer.id,
                    "id3": seed.unmapped_event.id,
                },
            )
            await cleanup.execute(
                text("DELETE FROM service_orders WHERE id = :id"), {"id": seed.so.id}
            )
            await cleanup.execute(
                text("DELETE FROM work_orders WHERE id = :id"), {"id": seed.wo.id}
            )
            await cleanup.execute(
                text("DELETE FROM batch_manifests WHERE id = :id"), {"id": seed.batch.id}
            )
            await cleanup.execute(
                text("DELETE FROM meter_assets WHERE id = :id"), {"id": seed.meter.id}
            )
            await cleanup.commit()
