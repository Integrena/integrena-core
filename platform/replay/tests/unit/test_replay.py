"""Unit tests for idempotent, reason-audited 4-stage UniversalReplayCoordinator & mappers."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from replay import (
    ExecuteReplayCommandDTO,
    ReplayAuditRecord,
    ReplayLedgerRepositoryPort,
    ReplayPreviewRequestDTO,
    ReplayPreviewResponseDTO,
    ReplayStage,
    ReplayStatus,
    ReplayTargetType,
    StageReplayProcessorPort,
    UniversalReplayCoordinator,
    replay_ledger_to_domain,
    replay_ledger_to_record,
)
from seedwork import ConflictError, DomainError, JsonDict, Result, TransientError


class _InMemoryReplayLedger(ReplayLedgerRepositoryPort):
    def __init__(self) -> None:
        self._by_key: dict[str, ReplayAuditRecord] = {}
        self._by_id: dict[str, ReplayAuditRecord] = {}

    async def get_by_idempotency_key(self, idempotency_key: str) -> ReplayAuditRecord | None:
        return self._by_key.get(idempotency_key)

    async def create_record(self, record: ReplayAuditRecord) -> Result[bool, DomainError]:
        if record.idempotency_key in self._by_key:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_REPLAY_IDEMPOTENCY_KEY",
                    message=f"Duplicate key '{record.idempotency_key}'.",
                )
            )
        self._by_key[record.idempotency_key] = record
        self._by_id[record.id] = record
        return Result.ok(True)

    async def mark_status(
        self,
        replay_id: str,
        *,
        status: ReplayStatus,
        error_message: str | None = None,
    ) -> None:
        rec = self._by_id[replay_id]
        rec.status = status
        rec.error_message = error_message


class _StubStageProcessor(StageReplayProcessorPort):
    def __init__(self, stage: ReplayStage, *, should_fail: bool = False) -> None:
        self.stage = stage
        self._should_fail = should_fail
        self.call_count = 0
        self.last_trace_id: str | None = None
        self.last_actor: str | None = None
        self.last_reason: str | None = None

    async def preview_replay(
        self,
        target_id: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[ReplayPreviewResponseDTO, DomainError]:
        return Result.ok(
            ReplayPreviewResponseDTO(
                target_id=target_id,
                target_type=ReplayTargetType.BATCH,
                target_stage=self.stage,
                affected_entity_count=12,
                total_record_count=960,
                window_start_utc=datetime(2026, 10, 1, 0, 0, tzinfo=UTC),
                window_end_utc=datetime(2026, 10, 2, 0, 0, tzinfo=UTC),
                estimated_duration_seconds=3.5,
                will_deliver_to_egress=True,
                requires_idempotency_key=True,
            )
        )

    async def replay_stage(
        self,
        target_id: str,
        new_trace_id: str,
        parent_trace_id: str,
        *,
        actor: str,
        reason: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[bool, DomainError]:
        self.call_count += 1
        self.last_trace_id = new_trace_id
        self.last_actor = actor
        self.last_reason = reason
        if self._should_fail:
            return Result.fail(
                TransientError(
                    code="REPLAY_DISPATCH_FAILED",
                    message="Temporal worker unavailable.",
                    remediation_hint="Verify Temporal server health and retry.",
                )
            )
        return Result.ok(True)


@pytest.mark.asyncio
async def test_replay_coordinator_executes_once_per_idempotency_key() -> None:
    ledger = _InMemoryReplayLedger()
    coordinator = UniversalReplayCoordinator(ledger)
    processor = _StubStageProcessor(ReplayStage.STAGE_2_QUARANTINE)
    coordinator.register_processor(processor)

    preview_res = await coordinator.preview(
        ReplayPreviewRequestDTO(
            target_id="ig_bat_92",
            target_stage=ReplayStage.STAGE_2_QUARANTINE,
        )
    )
    assert preview_res.is_ok
    assert preview_res.unwrap().total_record_count == 960

    cmd = ExecuteReplayCommandDTO(
        target_id="ig_bat_92",
        target_stage=ReplayStage.STAGE_2_QUARANTINE,
        actor="ops.engineer@utility.com",
        reason="MeterAsset synced from CIS",
        idempotency_key="rpl-idem-92",
    )
    first = await coordinator.execute(cmd)
    second = await coordinator.execute(cmd)
    assert first.is_ok and second.is_ok
    assert first.unwrap().replay_id == second.unwrap().replay_id
    assert processor.call_count == 1
    assert processor.last_actor == "ops.engineer@utility.com"
    assert processor.last_reason == "MeterAsset synced from CIS"


@pytest.mark.asyncio
async def test_replay_coordinator_rejects_idempotency_key_conflict() -> None:
    ledger = _InMemoryReplayLedger()
    coordinator = UniversalReplayCoordinator(ledger)
    coordinator.register_processor(_StubStageProcessor(ReplayStage.STAGE_2_QUARANTINE))

    first = await coordinator.execute(
        ExecuteReplayCommandDTO(
            target_id="ig_bat_92",
            target_stage=ReplayStage.STAGE_2_QUARANTINE,
            actor="ops@utility.com",
            reason="Initial replay",
            idempotency_key="rpl-shared-key",
        )
    )
    assert first.is_ok

    conflict = await coordinator.execute(
        ExecuteReplayCommandDTO(
            target_id="ig_bat_99",
            target_stage=ReplayStage.STAGE_2_QUARANTINE,
            actor="ops@utility.com",
            reason="Different target with same key",
            idempotency_key="rpl-shared-key",
        )
    )
    assert conflict.is_err
    assert conflict.unwrap_err().code == "REPLAY_IDEMPOTENCY_CONFLICT"


@pytest.mark.asyncio
async def test_replay_coordinator_rejects_blank_reason() -> None:
    coordinator = UniversalReplayCoordinator(_InMemoryReplayLedger())
    res = await coordinator.execute(
        ExecuteReplayCommandDTO(
            target_id="ig_bat_1",
            target_stage=ReplayStage.STAGE_0_SOURCE_REFETCH,
            actor="ops@utility.com",
            reason="   ",
            idempotency_key="idem-blank",
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "MISSING_REPLAY_REASON"


@pytest.mark.asyncio
async def test_replay_coordinator_fails_on_unregistered_stage() -> None:
    coordinator = UniversalReplayCoordinator(_InMemoryReplayLedger())
    assert (
        await coordinator.preview(
            ReplayPreviewRequestDTO(
                target_id="ig_bat_1",
                target_stage=ReplayStage.STAGE_0_SOURCE_REFETCH,
            )
        )
    ).unwrap_err().code == "UNSUPPORTED_REPLAY_STAGE"
    assert (
        await coordinator.execute(
            ExecuteReplayCommandDTO(
                target_id="ig_bat_1",
                target_stage=ReplayStage.STAGE_0_SOURCE_REFETCH,
                actor="ops@utility.com",
                reason="Refetch",
                idempotency_key="idem-1",
            )
        )
    ).unwrap_err().code == "UNSUPPORTED_REPLAY_STAGE"


@pytest.mark.asyncio
async def test_replay_coordinator_marks_failed_status_on_processor_error() -> None:
    ledger = _InMemoryReplayLedger()
    coordinator = UniversalReplayCoordinator(ledger)
    coordinator.register_processor(
        _StubStageProcessor(ReplayStage.STAGE_3_SILVER_EGRESS, should_fail=True)
    )
    exec_res = await coordinator.execute(
        ExecuteReplayCommandDTO(
            target_id="ig_bat_77",
            target_stage=ReplayStage.STAGE_3_SILVER_EGRESS,
            actor="ops@utility.com",
            reason="Retry SAP outage",
            idempotency_key="idem-77",
        )
    )
    assert exec_res.is_err
    assert exec_res.unwrap_err().code == "REPLAY_DISPATCH_FAILED"
    stored = await ledger.get_by_idempotency_key("idem-77")
    assert stored is not None
    assert stored.status is ReplayStatus.FAILED


def test_replay_ledger_mapper_round_trips_all_fields() -> None:
    audit = ReplayAuditRecord(
        id="ig_rpl_1",
        idempotency_key="idem-1",
        target_type=ReplayTargetType.METER,
        target_id="MTR-100",
        target_stage=ReplayStage.STAGE_1_BRONZE_RAW,
        trace_id="ig_trc_2",
        parent_trace_id="ig_trc_1",
        original_trace_id="ig_trc_1",
        correlation_id="SP-100",
        actor="ops@utility.com",
        reason="Fixed multiplier",
        payload_sha256="d" * 64,
        payload_override={"multiplier": "2.0"},
        affected_records=96,
        status=ReplayStatus.IN_FLIGHT,
        created_at=datetime(2026, 10, 31, 0, 0, tzinfo=UTC),
    )
    restored = replay_ledger_to_domain(replay_ledger_to_record(audit))
    assert restored == audit


class _RacingReplayLedger(_InMemoryReplayLedger):
    """Simulates a concurrent writer winning the unique key insert between read and create."""

    def __init__(self, pre_seeded: ReplayAuditRecord) -> None:
        super().__init__()
        self._pre_seeded = pre_seeded
        self._first_read = True

    async def get_by_idempotency_key(self, idempotency_key: str) -> ReplayAuditRecord | None:
        if self._first_read:
            self._first_read = False
            return None
        return self._pre_seeded if self._pre_seeded.idempotency_key == idempotency_key else None

    async def create_record(self, record: ReplayAuditRecord) -> Result[bool, DomainError]:
        return Result.fail(
            ConflictError(code="DUPLICATE_REPLAY_IDEMPOTENCY_KEY", message="concurrent insert")
        )


@pytest.mark.asyncio
async def test_replay_coordinator_resolves_concurrent_insert_race_idempotently() -> None:
    cmd = ExecuteReplayCommandDTO(
        target_id="ig_bat_race",
        target_stage=ReplayStage.STAGE_2_QUARANTINE,
        actor="ops@utility.com",
        reason="Concurrent retry",
        idempotency_key="idem-race-1",
    )
    winning_coordinator = UniversalReplayCoordinator(_InMemoryReplayLedger())
    winning_coordinator.register_processor(_StubStageProcessor(ReplayStage.STAGE_2_QUARANTINE))
    winner_res = (await winning_coordinator.execute(cmd)).unwrap()

    seed_ledger = _InMemoryReplayLedger()
    seed_coord = UniversalReplayCoordinator(seed_ledger)
    seed_coord.register_processor(_StubStageProcessor(ReplayStage.STAGE_2_QUARANTINE))
    await seed_coord.execute(cmd)
    stored_winner = await seed_ledger.get_by_idempotency_key("idem-race-1")
    assert stored_winner is not None and winner_res.target_id == "ig_bat_race"

    racing_coord = UniversalReplayCoordinator(_RacingReplayLedger(stored_winner))
    racing_proc = _StubStageProcessor(ReplayStage.STAGE_2_QUARANTINE)
    racing_coord.register_processor(racing_proc)

    raced = await racing_coord.execute(cmd)
    assert raced.is_ok
    assert raced.unwrap().replay_id == stored_winner.id
    assert racing_proc.call_count == 0


@pytest.mark.unit
def test_replay_coordinator_rejects_duplicate_stage_registration() -> None:
    coordinator = UniversalReplayCoordinator(_InMemoryReplayLedger())
    coordinator.register_processor(_StubStageProcessor(ReplayStage.STAGE_3_SILVER_EGRESS))
    with pytest.raises(ValueError, match="Duplicate replay processor registration"):
        coordinator.register_processor(_StubStageProcessor(ReplayStage.STAGE_3_SILVER_EGRESS))
