"""Unit tests for OutageBatchWorkflow, OutageBatchActivities, and outage event parsing."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime

import pytest
from temporalio.exceptions import ApplicationError as TemporalApplicationError

import energy.workflows.definitions as energy_workflows
from audit import RawEventAudit
from energy.entities.models import (
    GridTopology,
    HesVendor,
    InboundMeterEvent,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy.manifest import build_module
from energy.workflows.activities import (
    OutageBatchActivities,
    parse_outage_event_bytes,
)
from energy.workflows.contracts import (
    DEFAULT_OUTAGE_CONSUMER_GROUP,
    OUTAGE_TELEMETRY_TRIGGER_NAME,
    UtilityTopic,
)
from energy.workflows.definitions import OutageBatchWorkflow
from runtime.worker import validate_stream_triggers_against_catalog
from seedwork import DomainError, Result
from temporal import (
    StreamBatchMessageDto,
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    WorkflowTaskQueue,
    discover_workflow_catalog,
)

from ._fakes import (
    FakeOmsPublisher,
    InMemoryMeterAssetRepo,
    InMemoryMeterEventRepo,
    make_meter_asset,
)


def _to_stream_messages(
    payloads: Sequence[tuple[int, int, bytes, str]],
) -> tuple[StreamBatchMessageDto, ...]:
    return tuple(
        StreamBatchMessageDto.from_raw(
            topic=UtilityTopic.OUTAGES_REALTIME.value,
            ack_token=f"{partition}:{offset}",
            message_id=f"msg-{offset}",
            payload_bytes=payload_bytes,
            key=key,
            partition=partition,
            offset=offset,
        )
        for partition, offset, payload_bytes, key in payloads
    )


@pytest.mark.unit
def test_outage_batch_workflow_declares_critical_stream_trigger() -> None:
    catalog = discover_workflow_catalog(energy_workflows)
    triggers = validate_stream_triggers_against_catalog((build_module(),), catalog)
    spec = triggers.get(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    assert OutageBatchWorkflow in catalog.workflows_for_tier(WorkflowTaskQueue.CRITICAL)
    assert spec.workflow_type_name == "energy.OutageBatchWorkflow"
    assert spec.task_queue is WorkflowTaskQueue.CRITICAL
    assert spec.topic == UtilityTopic.OUTAGES_REALTIME.value
    assert spec.consumer_group == DEFAULT_OUTAGE_CONSUMER_GROUP


@pytest.mark.unit
def test_parse_outage_event_bytes_rejects_invalid_inputs() -> None:
    assert "JSON object" in parse_outage_event_bytes(b"[]").unwrap_err().message
    assert "non-empty string" in parse_outage_event_bytes(b"{}").unwrap_err().message

    naive = json.dumps(
        {
            "external_outage_id": "out-1",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    assert "timezone-aware" in parse_outage_event_bytes(naive).unwrap_err().message

    oversized_serial = json.dumps(
        {
            "external_outage_id": "out-1",
            "meter_serial": "M" * 200,
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    assert "meter_serial" in parse_outage_event_bytes(oversized_serial).unwrap_err().message

    nul_poison = json.dumps(
        {
            "external_outage_id": "out-\x00poison",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    assert "control/NUL" in parse_outage_event_bytes(nul_poison).unwrap_err().message

    bad_optional = json.dumps(
        {
            "external_outage_id": "out-opt-1",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
            "feeder_id": 123,
        }
    ).encode("utf-8")
    assert (
        "feeder_id must be a string" in parse_outage_event_bytes(bad_optional).unwrap_err().message
    )

    ctrl_optional = json.dumps(
        {
            "external_outage_id": "out-opt-2",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
            "feeder_id": "FDR\x00BAD",
        }
    ).encode("utf-8")
    assert "control/NUL" in parse_outage_event_bytes(ctrl_optional).unwrap_err().message

    oversized_optional = json.dumps(
        {
            "external_outage_id": "out-opt-3",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
            "feeder_id": "F" * 200,
        }
    ).encode("utf-8")
    assert (
        "feeder_id exceeds max length"
        in parse_outage_event_bytes(oversized_optional).unwrap_err().message
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_batch_activities_chunks_unmapped_singles_into_batched_oms_calls() -> None:
    meter_event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsPublisher()
    activities = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=meter_event_repo,
        oms_publisher=oms,
    )
    messages = _to_stream_messages(
        [
            (
                0,
                i,
                json.dumps(
                    {
                        "external_outage_id": f"out-u-{i}",
                        "meter_serial": f"M-U-{i}",
                        "hes_vendor": "itron",
                        "detected_at_utc": "2026-06-01T10:00:00+00:00",
                        "severity": "SINGLE_METER",
                    }
                ).encode("utf-8"),
                f"M-U-{i}",
            )
            for i in range(150)
        ]
    )
    outcome = await activities.process_outage_batch(
        StreamBatchWorkflowInput(
            batch_id="b-150",
            source_topic=UtilityTopic.OUTAGES_REALTIME.value,
            messages=messages,
        )
    )
    assert outcome.received_count == 150
    assert outcome.processed_count == 150
    assert outcome.nack_batch is False
    assert len(oms.published) == 2
    assert sum(len(batch) for _, _, batch in oms.published) == 150


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_batch_activities_enriches_topology_and_rejects_corrupt() -> None:
    asset_repo = InMemoryMeterAssetRepo(
        [
            make_meter_asset("M-100", HesVendor.LANDIS_GYR, "lg-1"),
            make_meter_asset("M-101", HesVendor.LANDIS_GYR, "lg-1"),
        ],
        topologies=(
            GridTopology.create(
                service_point_code="SP-10",
                feeder_id="FDR-ALPHA",
                transformer_id="TX-10",
            ).unwrap(),
        ),
    )
    meter_event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsPublisher()
    activities = OutageBatchActivities(
        meter_asset_repo=asset_repo,
        meter_event_repo=meter_event_repo,
        oms_publisher=oms,
    )
    valid_1 = json.dumps(
        {
            "external_outage_id": "out-100",
            "meter_serial": "M-100",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "FEEDER",
        }
    ).encode("utf-8")
    valid_2 = json.dumps(
        {
            "external_outage_id": "out-101",
            "meter_serial": "M-101",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:01+00:00",
            "severity": "FEEDER",
        }
    ).encode("utf-8")
    outcome = await activities.process_batch_messages(
        _to_stream_messages(
            [
                (0, 10, valid_1, "M-100"),
                (0, 11, valid_2, "M-101"),
                (0, 12, b"{not-json", "M-BAD"),
            ]
        )
    )
    assert outcome.received_count == 3
    assert outcome.processed_count == 2
    assert len(outcome.rejected_coordinates) == 1
    assert outcome.rejected_coordinates[0].ack_token == "0:12"
    assert asset_repo.batch_lookup_calls == 1
    assert len(oms.published) == 1
    assert len(oms.published[0][2]) == 2
    assert meter_event_repo.records["out-100"].feeder_id == "FDR-ALPHA"
    assert oms.published[0][1] == "FDR-ALPHA"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_batch_activities_deduplicates_skips_restored_and_groups_xfmr() -> None:
    meter_event_repo = InMemoryMeterEventRepo()
    t0 = datetime(2026, 6, 1, 9, 0, tzinfo=UTC)
    resolved = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="out-already-restored",
            meter_serial="M-R",
            hes_vendor="landis_gyr",
            detected_at_utc=t0,
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.SINGLE_METER,
        )
    ).unwrap()
    await meter_event_repo.bulk_upsert([resolved])
    await meter_event_repo.mark_resolved(
        external_event_id="out-already-restored",
        resolved_at_utc=datetime(2026, 6, 1, 9, 30, tzinfo=UTC),
    )

    oms = FakeOmsPublisher()
    activities = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=meter_event_repo,
        oms_publisher=oms,
    )
    assert (await activities.process_batch_messages(())).received_count == 0

    all_bad = await activities.process_batch_messages(
        _to_stream_messages([(1, 5, b"poison", "M-POISON")])
    )
    assert all_bad.processed_count == 0
    assert len(all_bad.rejected_coordinates) == 1

    dup_a = json.dumps(
        {
            "external_outage_id": "out-dup",
            "meter_serial": "M-D",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
            "transformer_id": "TX-900",
        }
    ).encode("utf-8")
    dup_b = json.dumps(
        {
            "external_outage_id": "out-dup",
            "meter_serial": "M-D",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:01+00:00",
            "severity": "FEEDER",
        }
    ).encode("utf-8")
    stale_restored = json.dumps(
        {
            "external_outage_id": "out-already-restored",
            "meter_serial": "M-R",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T09:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    outcome = await activities.process_batch_messages(
        _to_stream_messages(
            [
                (0, 1, dup_a, "M-D"),
                (0, 2, dup_b, "M-D"),
                (0, 3, stale_restored, "M-R"),
            ]
        )
    )
    assert isinstance(outcome, StreamBatchWorkflowOutcome)
    assert len(oms.published) == 1
    assert oms.published[0][1] == "TX-900"
    assert len(oms.published[0][2]) == 1
    assert oms.published[0][2][0].external_event_id == "out-dup"
    assert oms.published[0][2][0].severity is MeterEventSeverity.FEEDER
    assert meter_event_repo.records["out-already-restored"].status is MeterEventStatus.RESOLVED


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_batch_activities_nacks_and_raises_retryable_on_db_or_oms_failure() -> None:
    payload = json.dumps(
        {
            "external_outage_id": "out-retry",
            "meter_serial": "M-200",
            "hes_vendor": "itron",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    messages = _to_stream_messages([(0, 0, payload, "M-200")])

    failing_db = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(fail_upsert=True),
        oms_publisher=FakeOmsPublisher(),
    )
    db_outcome = await failing_db.process_batch_messages(messages)
    assert db_outcome.nack_batch is True
    with pytest.raises(TemporalApplicationError):
        await failing_db.process_outage_batch(
            StreamBatchWorkflowInput(
                batch_id="b-fail",
                source_topic=UtilityTopic.OUTAGES_REALTIME.value,
                messages=messages,
            )
        )

    failing_oms = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(fail_publish=True),
    )
    oms_outcome = await failing_oms.process_batch_messages(messages)
    assert oms_outcome.nack_batch is True


class _InMemoryRawEventRepo:
    def __init__(self) -> None:
        self.recorded: list[RawEventAudit] = []

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return next((r for r in self.recorded if r.id == event_id), None)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return next((r for r in self.recorded if r.payload_sha256 == payload_sha256), None)

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        return next(
            (
                r
                for r in self.recorded
                if r.source_system == source_system
                and r.event_type == event_type
                and r.external_dedup_key == external_dedup_key
            ),
            None,
        )

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        return next(
            (
                r
                for r in self.recorded
                if r.source_system == source_system and r.external_dedup_key == external_dedup_key
            ),
            None,
        )

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.recorded = [r for r in self.recorded if r.id != event.id]
        self.recorded.append(event)
        return Result.ok(event)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_batch_activities_persists_inbound_raw_event_audit() -> None:
    raw_repo = _InMemoryRawEventRepo()
    activities = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=raw_repo,
    )
    payload = json.dumps(
        {
            "external_outage_id": "out-audit-1",
            "meter_serial": "M-AUDIT-1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "FEEDER",
            "feeder_id": "FDR-AUDIT",
        }
    ).encode("utf-8")
    outcome = await activities.process_outage_batch(
        StreamBatchWorkflowInput(
            batch_id="batch-audit-1",
            source_topic=UtilityTopic.OUTAGES_REALTIME.value,
            messages=_to_stream_messages([(0, 42, payload, "M-AUDIT-1")]),
        )
    )
    assert outcome.processed_count == 1
    assert len(raw_repo.recorded) == 1
    audit = raw_repo.recorded[0]
    assert audit.correlation_id == "batch-audit-1"
    assert audit.source_system == "landis_gyr"
    assert audit.request_payload_json is not None
    assert audit.request_payload_json["receivedCount"] == 1
    assert audit.response_payload_json is not None
    assert audit.response_payload_json["processedCount"] == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_batch_activities_audits_before_oms_failure_and_labels_multi_vendor() -> None:
    raw_repo = _InMemoryRawEventRepo()
    activities = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(fail_publish=True),
        raw_event_repo=raw_repo,
    )
    p1 = json.dumps(
        {
            "external_outage_id": "out-mv-1",
            "meter_serial": "M-MV-1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "FEEDER",
            "feeder_id": "FDR-MV",
        }
    ).encode("utf-8")
    p2 = json.dumps(
        {
            "external_outage_id": "out-mv-2",
            "meter_serial": "M-MV-2",
            "hes_vendor": "itron",
            "detected_at_utc": "2026-06-01T10:00:01+00:00",
            "severity": "FEEDER",
            "feeder_id": "FDR-MV",
        }
    ).encode("utf-8")
    outcome = await activities.process_batch_messages(
        _to_stream_messages([(0, 1, p1, "M-MV-1"), (0, 2, p2, "M-MV-2")]),
        correlation_id="batch-mv-fail",
        source_topic=UtilityTopic.OUTAGES_REALTIME.value,
    )
    assert outcome.nack_batch is True
    assert len(raw_repo.recorded) == 1
    audit = raw_repo.recorded[0]
    assert audit.source_system == "hes_multi_vendor"
    assert audit.status.value == "FAILED"
    assert audit.quarantine_reason_code == "OMS_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_batch_activities_persists_truncated_inline_audit_above_100kib() -> None:
    raw_repo = _InMemoryRawEventRepo()
    activities = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=raw_repo,
        object_storage=None,  # Force inline bounded summary fallback
    )
    large_msgs: list[tuple[int, int, bytes, str]] = []
    for idx in range(450):
        payload = json.dumps(
            {
                "external_outage_id": f"out-big-{idx:04d}",
                "meter_serial": f"M-BIG-{idx:04d}",
                "hes_vendor": "landis_gyr",
                "detected_at_utc": "2026-06-01T10:00:00+00:00",
                "severity": "FEEDER",
                "feeder_id": "FDR-BIG-1",
                "note": "x" * 220,
            }
        ).encode("utf-8")
        large_msgs.append((0, idx, payload, f"M-BIG-{idx:04d}"))

    outcome = await activities.process_batch_messages(
        _to_stream_messages(large_msgs),
        correlation_id="batch:oversized/1",
        source_topic=UtilityTopic.OUTAGES_REALTIME.value,
    )
    assert outcome.processed_count == 450
    assert len(raw_repo.recorded) == 1
    audit = raw_repo.recorded[0]
    assert audit.status.value == "NORMALIZED"
    assert audit.request_payload_json is not None
    assert audit.request_payload_json["truncated"] is True
    assert isinstance(audit.request_payload_json["originalPayloadBytes"], int)
    assert audit.request_payload_json["originalPayloadBytes"] > 100 * 1024


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_batch_activities_never_downgrades_terminal_normalized_audit() -> None:
    raw_repo = _InMemoryRawEventRepo()
    ok_activities = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=raw_repo,
    )
    payload = json.dumps(
        {
            "external_outage_id": "out-idem-norm",
            "meter_serial": "M-NORM-1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    msgs = _to_stream_messages([(0, 1, payload, "M-NORM-1")])
    await ok_activities.process_batch_messages(
        msgs, correlation_id="batch-norm-1", source_topic=UtilityTopic.OUTAGES_REALTIME.value
    )
    assert raw_repo.recorded[0].status.value == "NORMALIZED"

    # Replaying the exact same batch when OMS is later down must NEVER downgrade NORMALIZED -> FAILED
    failing_activities = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(fail_publish=True),
        raw_event_repo=raw_repo,
    )
    await failing_activities.process_batch_messages(
        msgs, correlation_id="batch-norm-1", source_topic=UtilityTopic.OUTAGES_REALTIME.value
    )
    assert raw_repo.recorded[0].status.value == "NORMALIZED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_batch_activities_keys_state_upgrades_distinctly() -> None:
    event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsPublisher()
    activities = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=event_repo,
        oms_publisher=oms,
    )
    msg_v1 = json.dumps(
        {
            "external_outage_id": "out-sev-upg-1",
            "meter_serial": "M-UPG-1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
            "details_json": {"voltage_v": 0.0},
        }
    ).encode("utf-8")
    msg_v2 = json.dumps(
        {
            "external_outage_id": "out-sev-upg-1",
            "meter_serial": "M-UPG-1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "FEEDER",
            "feeder_id": "FDR-UPG-1",
            "details_json": {"rssi": -81},
        }
    ).encode("utf-8")

    await activities.process_batch_messages(
        _to_stream_messages([(0, 1, msg_v1, "M-UPG-1")]),
        correlation_id="batch-upg-1",
    )
    await activities.process_batch_messages(
        _to_stream_messages([(0, 2, msg_v1, "M-UPG-1")]),
        correlation_id="batch-upg-2",
    )
    await activities.process_batch_messages(
        _to_stream_messages([(0, 3, msg_v2, "M-UPG-1")]),
        correlation_id="batch-upg-3",
    )
    assert len(oms.published) == 3
    # Identical state across different correlation IDs produces identical idempotency key
    assert oms.published[0][0] == oms.published[1][0]
    # Severity/feeder upgrade produces a distinct idempotency key (avoiding payload mismatch)
    assert oms.published[2][0] != oms.published[0][0]
    stored = await event_repo.get_by_external_id("out-sev-upg-1")
    assert stored is not None
    assert stored.details_json is not None
    assert stored.details_json["voltage_v"] == 0.0
    assert stored.details_json["rssi"] == -81


@pytest.mark.unit
def test_parse_outage_event_bytes_rejects_poison_details_json() -> None:
    nan_payload = (
        b'{"external_outage_id":"o-1","meter_serial":"M-1","hes_vendor":"itron",'
        b'"detected_at_utc":"2026-06-01T10:00:00+00:00","severity":"SINGLE_METER",'
        b'"details_json":{"voltage_v":NaN}}'
    )
    assert parse_outage_event_bytes(nan_payload).unwrap_err().code == "INVALID_OUTAGE_PAYLOAD"

    nul_payload = json.dumps(
        {
            "external_outage_id": "o-2",
            "meter_serial": "M-1",
            "hes_vendor": "itron",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
            "details_json": {"note": "bad\x00byte"},
        }
    ).encode("utf-8")
    assert parse_outage_event_bytes(nul_payload).unwrap_err().code == "INVALID_OUTAGE_PAYLOAD"

    non_dict_details = json.dumps(
        {
            "external_outage_id": "o-3",
            "meter_serial": "M-1",
            "hes_vendor": "itron",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
            "details_json": ["not", "an", "object"],
        }
    ).encode("utf-8")
    assert parse_outage_event_bytes(non_dict_details).unwrap_err().code == "INVALID_OUTAGE_PAYLOAD"


@pytest.mark.unit
def test_parse_outage_event_bytes_rejects_non_outage_category() -> None:
    tamper_payload = json.dumps(
        {
            "external_outage_id": "o-4",
            "meter_serial": "M-1",
            "hes_vendor": "itron",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "event_category": "TAMPER",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    assert parse_outage_event_bytes(tamper_payload).unwrap_err().code == "NON_OUTAGE_METER_EVENT"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_batch_activities_quarantines_intra_batch_identity_conflicts() -> None:
    event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsPublisher()
    activities = OutageBatchActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=event_repo,
        oms_publisher=oms,
    )
    msg_a = json.dumps(
        {
            "external_outage_id": "shared-ext-id",
            "meter_serial": "MTR-A",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
            "details_json": {"owner": "A"},
        }
    ).encode("utf-8")
    msg_b_conflict = json.dumps(
        {
            "external_outage_id": "shared-ext-id",
            "meter_serial": "MTR-B",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T09:59:00+00:00",
            "severity": "FEEDER",
            "feeder_id": "FDR-B",
            "details_json": {"owner": "B"},
        }
    ).encode("utf-8")
    outcome = await activities.process_batch_messages(
        _to_stream_messages([(0, 10, msg_a, "MTR-A"), (0, 11, msg_b_conflict, "MTR-B")]),
        correlation_id="batch-conflict-1",
    )
    assert outcome.processed_count == 1
    assert [c.ack_token for c in outcome.rejected_coordinates] == ["0:11"]
    stored = await event_repo.get_by_external_id("shared-ext-id")
    assert stored is not None
    assert stored.meter_serial == "MTR-A"
    assert stored.severity is MeterEventSeverity.SINGLE_METER
    assert stored.feeder_id is None
    assert stored.details_json == {"owner": "A"}
