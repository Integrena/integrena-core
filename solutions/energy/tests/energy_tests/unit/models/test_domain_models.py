"""Pure unit tests for Phase 1 canonical domain models, invariants, and aggregates."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import MappingProxyType
from typing import ClassVar

import pytest

from connections import (
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageNode,
)
from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    CanonicalMeterReading,
    Consumer,
    DeliveryMode,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    FeederEventGroup,
    GemEntityType,
    HesVendor,
    InboundMeterEvent,
    MdmExtractCommand,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterLifecycleStatus,
    ProfileType,
    QualityFlag,
    ReadingKind,
    ServiceOrder,
    ServiceOrderType,
    WorkOrder,
)
from entity_map import GlobalEntityMapEntry
from seedwork import UNSET, AggregateRoot, DomainEvent, ReadOnlyJsonValue, resolve_unset

pytestmark = pytest.mark.unit


def _utc(year: int, month: int, day: int, hour: int = 0) -> datetime:
    return datetime(year, month, day, hour, 0, tzinfo=UTC)


def test_meter_asset_create_validates_scd2_fields() -> None:
    res = MeterAsset.create(
        meter_serial="LG-88412093",
        iana_timezone="Asia/Kolkata",
        effective_from_utc=_utc(2026, 10, 1),
        service_point_code="SP-100",
        manufacturer="Landis+Gyr",
        model_code="E650",
        multiplier=Decimal("1.5"),
        register_digits=6,
        is_solar_bidirectional=True,
    )
    assert res.is_ok
    asset = res.unwrap()
    assert asset.id.startswith("ig_mtr_")
    assert asset.is_current is True
    assert asset.lifecycle_status is MeterLifecycleStatus.ENERGIZED
    assert asset.effective_to_utc is None
    assert asset.is_effective_at(_utc(2026, 10, 15)) is True
    assert asset.is_effective_at(_utc(2026, 9, 30)) is False


def test_meter_asset_rejects_invalid_iana_timezone() -> None:
    res = MeterAsset.create(
        meter_serial="LG-88412093",
        iana_timezone="Mars/Olympus_Mons",
        effective_from_utc=_utc(2026, 10, 1),
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_TIMEZONE"


def test_meter_asset_rejects_non_positive_multiplier() -> None:
    res = MeterAsset.create(
        meter_serial="LG-88412093",
        iana_timezone="UTC",
        effective_from_utc=_utc(2026, 10, 1),
        multiplier=Decimal("0"),
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_MULTIPLIER"


def test_meter_asset_rejects_naive_effective_timestamp() -> None:
    res = MeterAsset.create(
        meter_serial="LG-88412093",
        iana_timezone="UTC",
        effective_from_utc=datetime(2026, 10, 1, 0, 0),
    )
    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


def test_meter_asset_supersede_closes_old_window() -> None:
    old = MeterAsset.create(
        meter_serial="MTR-A",
        iana_timezone="America/Chicago",
        effective_from_utc=_utc(2026, 10, 1),
    ).unwrap()
    closed_res = old.close_at(_utc(2026, 10, 15))
    assert closed_res.is_ok
    closed = closed_res.unwrap()
    assert closed.is_current is False
    assert closed.is_effective_at(_utc(2026, 10, 14)) is True
    assert closed.is_effective_at(_utc(2026, 10, 15)) is False


def test_meter_asset_close_rejects_earlier_timestamp() -> None:
    old = MeterAsset.create(
        meter_serial="MTR-A",
        iana_timezone="UTC",
        effective_from_utc=_utc(2026, 10, 15),
    ).unwrap()
    assert old.close_at(_utc(2026, 10, 10)).is_err


def test_canonical_meter_reading_preserves_dual_timestamps() -> None:
    res = CanonicalMeterReading.create(
        meter_serial="ZNS-001",
        service_point_id="SP-100",
        profile_type=ProfileType.MONTHLY_BILLING,
        obis_code="1-0:1.6.0*255",
        reading_kind=ReadingKind.MAX_DEMAND_ACTIVE,
        tariff_tier=0,
        captured_at_utc=_utc(2026, 10, 31),
        measured_at_utc=_utc(2026, 10, 7, 14),
        interval_start_utc=None,
        local_timestamp="2026-10-07T19:30:00+05:30",
        is_dst_transition=False,
        value=Decimal("42.75"),
        unit="kW",
        revision=1,
        status_word=0,
        reading_reason=1,
        data_source=1,
        quality_flag=QualityFlag.VALIDATED,
        source_hes=HesVendor.ZONOS.value,
        source_batch_id="ig_bat_001",
    )
    assert res.is_ok
    reading = res.unwrap()
    assert reading.captured_at_utc == _utc(2026, 10, 31)
    assert reading.measured_at_utc == _utc(2026, 10, 7, 14)
    assert reading.revision == 1


def test_canonical_meter_reading_rejects_negative_revision() -> None:
    res = CanonicalMeterReading.create(
        meter_serial="ZNS-001",
        service_point_id=None,
        profile_type=ProfileType.INTERVAL_LOAD,
        obis_code="1-0:1.8.0*255",
        reading_kind=ReadingKind.ACTIVE_ENERGY_IMPORT,
        tariff_tier=0,
        captured_at_utc=_utc(2026, 10, 31),
        measured_at_utc=_utc(2026, 10, 31),
        interval_start_utc=_utc(2026, 10, 31) - timedelta(minutes=15),
        local_timestamp="2026-10-31T00:00:00+00:00",
        is_dst_transition=False,
        value=Decimal("1.25"),
        unit="kWh",
        revision=-1,
        status_word=0,
        reading_reason=None,
        data_source=None,
        quality_flag=QualityFlag.VALIDATED,
        source_hes="custom_regional_hes",
        source_batch_id="ig_bat_001",
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_REVISION"


def test_batch_manifest_enforces_zero_loss_reconciliation() -> None:
    batch = BatchManifest.received(
        hes_vendor=HesVendor.LANDIS_GYR.value,
        hes_endpoint_key="lg_north",
        bronze_uri="s3://integrena-data/bronze/batch.csv",
        bronze_sha256="a" * 64,
        bronze_bytes=1024,
        raw_row_count=1000,
        received_at_utc=_utc(2026, 10, 31),
        correlation_id="corr-1",
    ).unwrap()
    assert batch.id.startswith("ig_bat_")
    assert batch.status is BatchStatus.RECEIVED

    assert (
        BatchManifest.received(
            hes_vendor=HesVendor.LANDIS_GYR.value,
            hes_endpoint_key="lg_north",
            bronze_uri="s3://integrena-data/bronze/batch.csv",
            bronze_sha256="not-a-sha256",
            bronze_bytes=1024,
            raw_row_count=1000,
            received_at_utc=_utc(2026, 10, 31),
        )
        .unwrap_err()
        .code
        == "INVALID_BRONZE_SHA256"
    )
    assert (
        BatchManifest.received(
            hes_vendor=HesVendor.LANDIS_GYR.value,
            hes_endpoint_key="lg_north",
            bronze_uri="s3://integrena-data/bronze/batch.csv",
            bronze_sha256="a" * 64,
            bronze_bytes=-1,
            raw_row_count=1000,
            received_at_utc=_utc(2026, 10, 31),
        )
        .unwrap_err()
        .code
        == "INVALID_BATCH_METRICS"
    )
    assert (
        BatchManifest.received(
            hes_vendor=HesVendor.LANDIS_GYR.value,
            hes_endpoint_key="lg_north",
            bronze_uri="s3://integrena-data/bronze/batch.csv",
            bronze_sha256="a" * 64,
            bronze_bytes=1024,
            raw_row_count=1000,
            received_at_utc=datetime(2026, 10, 31, 0, 0),
        )
        .unwrap_err()
        .code
        == "NAIVE_TIMESTAMP"
    )

    bad = batch.mark_normalized(
        silver_uri="s3://integrena-data/silver/batch.parquet",
        quarantine_uri=None,
        valid_row_count=900,
        quarantined_row_count=50,
        duplicate_row_count=10,
        normalized_at_utc=_utc(2026, 10, 31, 1),
    )
    assert bad.is_err
    assert bad.unwrap_err().code == "ZERO_LOSS_RECONCILIATION_MISMATCH"

    good = batch.mark_normalized(
        silver_uri="s3://integrena-data/silver/batch.parquet",
        quarantine_uri="s3://integrena-data/quarantine/batch.parquet",
        valid_row_count=900,
        quarantined_row_count=90,
        duplicate_row_count=10,
        normalized_at_utc=_utc(2026, 10, 31, 1),
    )
    assert good.is_ok
    normalized = good.unwrap()
    assert normalized.status is BatchStatus.NORMALIZED
    assert normalized.is_zero_loss_balanced is True


def test_workflow_domain_models_construct_cleanly() -> None:
    cmd = MdmExtractCommand(
        correlation_id="mdm-corr-1",
        requested_by_system="oracle_mdm",
        range_start_utc=_utc(2026, 10, 1),
        range_end_utc=_utc(2026, 10, 2),
        delivery_mode=DeliveryMode.STREAMING,
        meter_serials=("MTR-1", "MTR-2"),
    )
    job = ExtractionJob(
        id=f"{EnergyIdPrefix.EXTRACTION_JOB.value}_001",
        correlation_id=cmd.correlation_id,
        temporal_workflow_id="wf-mdm-1",
        requested_by_system=cmd.requested_by_system,
        range_start_utc=cmd.range_start_utc,
        range_end_utc=cmd.range_end_utc,
        delivery_mode=cmd.delivery_mode,
        total_slices=2,
        completed_slices=0,
        failed_slices=0,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=_utc(2026, 10, 2),
    )
    slc = ExtractionSlice(
        id=f"{EnergyIdPrefix.EXTRACTION_SLICE.value}_001",
        job_id=job.id,
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        slice_start_utc=cmd.range_start_utc,
        slice_end_utc=cmd.range_end_utc,
        meter_count=2,
        status=ExtractionSliceStatus.PENDING,
    )
    assert slc.job_id == job.id

    event = InboundMeterEvent(
        external_event_id="ext-mev-1",
        meter_serial="MTR-1",
        hes_vendor=HesVendor.ITRON.value,
        detected_at_utc=_utc(2026, 10, 2),
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        event_type_code="3.26.0.216",
        service_point_id="SP-1",
        transformer_id="TX-1",
        feeder_id="FDR-1",
    )
    record = MeterEvent.from_inbound(event).unwrap()
    assert record.id.startswith("ig_mev_")
    assert record.event_category is MeterEventCategory.OUTAGE
    assert record.status is MeterEventStatus.OPEN
    group = FeederEventGroup.create(
        feeder_id="FDR-1", event_ids=(record.id, f" {record.id} ")
    ).unwrap()
    assert group.affected_count == 1
    assert group.event_ids == (record.id,)
    assert FeederEventGroup.create(feeder_id=" ", event_ids=(record.id,)).is_err
    assert FeederEventGroup.create(feeder_id="FDR-1", event_ids=()).is_err

    # Deep immutability (including MappingProxyType wrapper & nested structures) and invariant enforcement
    nested_inner: dict[str, ReadOnlyJsonValue] = {"phase": "A"}
    mutable_details: dict[str, ReadOnlyJsonValue] = {"voltage_v": 0.0, "meta": nested_inner}
    wrapped_proxy = MappingProxyType(mutable_details)
    created = MeterEvent.create(
        external_event_id="ext-mev-imm",
        meter_serial="MTR-1",
        hes_vendor="ITRON",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.FEEDER,
        detected_at_utc=_utc(2026, 10, 2),
        details_json=wrapped_proxy,
    ).unwrap()
    mutable_details["voltage_v"] = 240.0
    nested_inner["phase"] = "C"
    assert created.hes_vendor == "itron"
    assert created.details_json is not None
    assert created.details_json["voltage_v"] == 0.0
    assert created.details_json["meta"] == {"phase": "A"}
    assert (
        MeterEvent.create(
            external_event_id=" ",
            meter_serial="MTR-1",
            hes_vendor="itron",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            detected_at_utc=_utc(2026, 10, 2),
        )
        .unwrap_err()
        .code
        == "INVALID_METER_EVENT"
    )
    t_det = _utc(2026, 10, 2)
    assert (
        MeterEvent.create(
            external_event_id="ext-bad-state",
            meter_serial="MTR-1",
            hes_vendor="itron",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            detected_at_utc=t_det,
            status=MeterEventStatus.RESOLVED,
        )
        .unwrap_err()
        .code
        == "INVALID_METER_EVENT_STATE"
    )
    assert (
        MeterEvent.create(
            external_event_id="ext-bad-resolved-pair",
            meter_serial="MTR-1",
            hes_vendor="itron",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            detected_at_utc=t_det,
            status=MeterEventStatus.RESOLVED,
            resolved_at_utc=t_det + timedelta(minutes=5),
            escalation_group_workflow_id="wf-orphan",
        )
        .unwrap_err()
        .code
        == "INVALID_METER_EVENT_STATE"
    )
    assert (
        MeterEvent.create(
            external_event_id="ext-bad-esc-ts",
            meter_serial="MTR-1",
            hes_vendor="itron",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            detected_at_utc=t_det,
            status=MeterEventStatus.ESCALATED,
            escalation_group_workflow_id="wf-1",
            escalated_at_utc=t_det - timedelta(seconds=1),
        )
        .unwrap_err()
        .code
        == "INVALID_ESCALATE_TIMESTAMP"
    )
    assert (
        MeterEvent.create(
            external_event_id="ext-bad-res-ts",
            meter_serial="MTR-1",
            hes_vendor="itron",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            detected_at_utc=t_det,
            status=MeterEventStatus.RESOLVED,
            resolved_at_utc=t_det - timedelta(seconds=1),
        )
        .unwrap_err()
        .code
        == "INVALID_RESOLVE_TIMESTAMP"
    )
    assert (
        MeterEvent.create(
            external_event_id="ext-open-wf",
            meter_serial="MTR-1",
            hes_vendor="itron",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            detected_at_utc=t_det,
            status=MeterEventStatus.OPEN,
            escalation_group_workflow_id="wf-illegal",
        )
        .unwrap_err()
        .code
        == "INVALID_METER_EVENT_STATE"
    )
    assert (
        MeterEvent.create(
            external_event_id="ext-escalating-no-lease",
            meter_serial="MTR-1",
            hes_vendor="itron",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            detected_at_utc=t_det,
            status=MeterEventStatus.ESCALATING,
            escalation_group_workflow_id="wf-1",
        )
        .unwrap_err()
        .code
        == "INVALID_METER_EVENT_STATE"
    )
    assert (
        MeterEvent.create(
            external_event_id="ext-escalated-no-ts",
            meter_serial="MTR-1",
            hes_vendor="itron",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            detected_at_utc=t_det,
            status=MeterEventStatus.ESCALATED,
            escalation_group_workflow_id="wf-1",
        )
        .unwrap_err()
        .code
        == "INVALID_METER_EVENT_STATE"
    )

    link = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_POINT,
        canonical_id="SP-1",
        external_system="sap_isu",
        external_id="SAP-9001",
        now_utc=_utc(2026, 10, 2),
    ).unwrap()
    wo = WorkOrder.create(
        external_work_order_id="WO-1",
        service_point_id="SP-1",
        work_type="METER_CHECK",
        created_at_utc=_utc(2026, 10, 2),
    ).unwrap()
    so = ServiceOrder.create(
        external_order_id="SO-1",
        service_point_id="SP-1",
        order_type=ServiceOrderType.MOVE_IN,
        requested_at_utc=_utc(2026, 10, 2),
    ).unwrap()
    assert link.external_system == "sap_isu"
    assert wo.service_point_id == so.service_point_id

    graph = PipelineGraphSpec(
        pipeline_id="mdm_extract",
        name="MDM Multi-HES Extract",
        stages=(
            PipelineStageNode("s1", "Ingress", "INGRESS"),
            PipelineStageNode("s2", "Silver", "SILVER"),
        ),
        edges=(PipelineEdge("s1", "s2"),),
    )
    assert len(graph.edges) == 1


@dataclass(frozen=True)
class _SampleEvent(DomainEvent):
    detail: str = ""


@dataclass(kw_only=True, eq=False)
class _SampleAggregate(AggregateRoot):
    ID_PREFIX: ClassVar[str] = "ig_tst"
    id: str


def test_aggregate_root_drains_domain_events() -> None:
    agg = _SampleAggregate(id=_SampleAggregate.new_id())
    assert agg.id.startswith("ig_tst_")
    evt = _SampleEvent(event_type="sample.created", aggregate_id=agg.id, detail="ok")
    agg.add_domain_event(evt)
    assert len(agg.domain_events) == 1
    pulled = agg.pull_domain_events()
    assert pulled == [evt]
    assert not agg.domain_events
    agg.add_domain_event(evt)
    agg.clear_domain_events()
    assert not agg.domain_events


def test_unset_sentinel_resolves_defaults() -> None:
    assert bool(UNSET) is False
    assert repr(UNSET) == "UNSET"
    assert resolve_unset(UNSET, "current") == "current"
    assert resolve_unset("updated", "current") == "updated"


def test_consumer_create_rejects_invalid_inputs() -> None:
    assert (
        Consumer.create(account_number="   ", full_name="Alice").unwrap_err().code
        == "INVALID_ACCOUNT_NUMBER"
    )
    assert (
        Consumer.create(account_number="ACC-1", full_name="  ").unwrap_err().code
        == "INVALID_CONSUMER_NAME"
    )
    assert (
        Consumer.create(
            account_number="ACC-1",
            full_name="Alice",
            email="not-an-email",
        )
        .unwrap_err()
        .code
        == "INVALID_CONSUMER_EMAIL"
    )
    naive = datetime(2026, 10, 2, 12, 0)
    assert Consumer.create(
        account_number="ACC-1",
        full_name="Alice",
        effective_from_utc=naive,
    ).is_err
    assert Consumer.create(
        account_number="ACC-1",
        full_name="Alice",
        updated_at_utc=naive,
    ).is_err
