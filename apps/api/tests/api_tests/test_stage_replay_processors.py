"""Unit tests for 4-stage ReplayProcessors preview, execution, and guardrails."""

from __future__ import annotations

from typing import cast

import pytest

from api.adapters import (
    BronzeReplayProcessor,
    QuarantineReplayProcessor,
    SilverEgressReplayProcessor,
    SourceRefetchReplayProcessor,
    build_default_stage_processors,
)
from api.ports import (
    OpsStorePort,
    ReplayWorkflowDispatcherPort,
    TemporalOpsPort,
)
from replay import (
    ExecuteReplayCommandDTO,
    ReplayPreviewRequestDTO,
    ReplayStage,
    ReplayStatus,
    ReplayTargetType,
    UniversalReplayCoordinator,
)

from ._fakes import FakeObjectStorage, FakeTemporalOps, InMemoryOpsStore
from ._temporal_replay_fakes import (
    InMemoryReplayLedger,
    StubTemporalClient,
    adapter_with_stub,
    sample_replay_records,
)


@pytest.mark.unit
async def test_stage_replay_processors_preview_across_all_four_stages() -> None:
    batch, job, failed_slice, delivered_slice, failed_delivery, delivered_delivery = (
        sample_replay_records()
    )
    store = InMemoryOpsStore(
        batches=(batch,),
        jobs=(job,),
        slices=(failed_slice, delivered_slice),
        deliveries=(failed_delivery, delivered_delivery),
    )
    storage = FakeObjectStorage(
        {
            "bronze/lg/u1.xml": b"<xml/>",
            "quarantine/lg/u1.parquet": b"PAR1",
            "silver/lg/u1.parquet": b"PAR1",
        }
    )
    stub = StubTemporalClient()
    temporal = adapter_with_stub(stub)
    ledger = InMemoryReplayLedger()
    coordinator = UniversalReplayCoordinator(ledger)
    for processor in build_default_stage_processors(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=cast("TemporalOpsPort", temporal),
        workflow_dispatcher=cast("ReplayWorkflowDispatcherPort", temporal),
    ):
        coordinator.register_processor(processor)

    cases = (
        (ReplayStage.STAGE_0_SOURCE_REFETCH, failed_slice.id, ReplayTargetType.SLICE, 250),
        (ReplayStage.STAGE_1_BRONZE_RAW, batch.id, ReplayTargetType.BATCH, 100),
        (ReplayStage.STAGE_2_QUARANTINE, batch.id, ReplayTargetType.BATCH, 5),
        (ReplayStage.STAGE_3_SILVER_EGRESS, failed_delivery.id, ReplayTargetType.RECORD, 95),
    )
    for stage, target_id, target_type, expected_count in cases:
        preview = await coordinator.preview(
            ReplayPreviewRequestDTO(
                target_id=target_id,
                target_stage=stage,
                target_type=target_type,
            )
        )
        assert preview.is_ok
        assert preview.unwrap().total_record_count == expected_count


@pytest.mark.unit
async def test_stage_replay_processors_execute_across_all_four_stages() -> None:
    batch, job, failed_slice, delivered_slice, failed_delivery, delivered_delivery = (
        sample_replay_records()
    )
    store = InMemoryOpsStore(
        batches=(batch,),
        jobs=(job,),
        slices=(failed_slice, delivered_slice),
        deliveries=(failed_delivery, delivered_delivery),
    )
    storage = FakeObjectStorage(
        {
            "bronze/lg/u1.xml": b"<xml/>",
            "quarantine/lg/u1.parquet": b"PAR1",
            "silver/lg/u1.parquet": b"PAR1",
        }
    )
    stub = StubTemporalClient()
    temporal = adapter_with_stub(stub)
    ledger = InMemoryReplayLedger()
    coordinator = UniversalReplayCoordinator(ledger)
    for processor in build_default_stage_processors(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=cast("TemporalOpsPort", temporal),
        workflow_dispatcher=cast("ReplayWorkflowDispatcherPort", temporal),
    ):
        coordinator.register_processor(processor)

    cases = (
        (ReplayStage.STAGE_0_SOURCE_REFETCH, failed_slice.id, ReplayTargetType.SLICE),
        (ReplayStage.STAGE_1_BRONZE_RAW, batch.id, ReplayTargetType.BATCH),
        (ReplayStage.STAGE_2_QUARANTINE, batch.id, ReplayTargetType.BATCH),
        (ReplayStage.STAGE_3_SILVER_EGRESS, failed_delivery.id, ReplayTargetType.RECORD),
    )
    for idx, (stage, target_id, target_type) in enumerate(cases):
        executed = await coordinator.execute(
            ExecuteReplayCommandDTO(
                target_id=target_id,
                target_stage=stage,
                target_type=target_type,
                actor="usr_admin",
                reason=f"Replay test {stage.value}",
                idempotency_key=f"idem-stage-{idx}",
            )
        )
        assert executed.is_ok
        assert executed.unwrap().status is ReplayStatus.IN_FLIGHT

    assert len(stub.started) == 4


@pytest.mark.unit
async def test_stage_replay_processors_enforce_guardrails() -> None:
    batch, job, failed_slice, delivered_slice, failed_delivery, delivered_delivery = (
        sample_replay_records()
    )
    store = InMemoryOpsStore(
        batches=(batch,),
        jobs=(job,),
        slices=(failed_slice, delivered_slice),
        deliveries=(failed_delivery, delivered_delivery),
    )
    storage = FakeObjectStorage({})
    fake_temporal = FakeTemporalOps()

    s0 = SourceRefetchReplayProcessor(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    delivered_slice_res = await s0.preview_replay(delivered_slice.id)
    assert delivered_slice_res.is_err
    assert delivered_slice_res.unwrap_err().code == "SLICE_ALREADY_DELIVERED"

    s1 = BronzeReplayProcessor(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    missing_bronze = await s1.preview_replay(batch.id)
    assert missing_bronze.is_err
    assert missing_bronze.unwrap_err().code == "BRONZE_ARTIFACT_MISSING"

    s2 = QuarantineReplayProcessor(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    missing_q = await s2.preview_replay("ig_bat_missing")
    assert missing_q.is_err
    assert missing_q.unwrap_err().code == "REPLAY_TARGET_NOT_FOUND"

    s3 = SilverEgressReplayProcessor(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    already_delivered = await s3.preview_replay(delivered_delivery.id)
    assert already_delivered.is_err
    assert already_delivered.unwrap_err().code == "DELIVERY_NOT_REPLAYABLE"
