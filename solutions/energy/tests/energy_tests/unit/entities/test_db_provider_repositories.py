"""Unit tests for DatabaseProvider session-per-operation adapters in energy_store."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from connections import SyncRun
from connections import adapters as connections_adapters
from connections.adapters import (
    DatabaseProviderOAuth2TokenRepository,
    DatabaseProviderSyncRunRepository,
)
from database import DatabaseProvider, run_db_read, run_db_write_result
from delivery_ledger import (
    DeliveryClaimResult,
    DeliveryLedgerEntry,
)
from delivery_ledger import adapters as delivery_ledger_adapters
from delivery_ledger.adapters import DatabaseProviderDeliveryLedgerRepository
from energy.entities.models import (
    BatchManifest,
    Consumer,
    DeliverySourceRefType,
    ExtractionJob,
    ExtractionSlice,
    ExtractionSliceStatus,
    GemEntityType,
    GridTopology,
    MeterAsset,
    MeterAssetVeeSnapshot,
    MeterEvent,
    MeterEventCategory,
    MeterHesBinding,
    MeterTopologySnapshot,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from energy.entities.repositories import db_provider as dpr
from energy.entities.repositories.db_provider import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderConsumerRepository,
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderGridTopologyRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterEventRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderPremiseRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderServicePointRepository,
    DatabaseProviderWorkOrderRepository,
)
from entity_map import GlobalEntityMapEntry
from entity_map import adapters as entity_map_adapters
from entity_map.adapters import DatabaseProviderGlobalEntityMapRepository
from http_client import OAuth2TokenRecord
from security import TokenCipherPort
from seedwork import ConflictError, DomainError, Result


class _StubSession:
    def __init__(self) -> None:
        self.committed = False
        self.rolled_back = False

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True


class _StubProvider:
    def __init__(self) -> None:
        self.sessions: list[_StubSession] = []

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        sess = _StubSession()
        self.sessions.append(sess)
        yield cast("AsyncSession", sess)

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        sess = _StubSession()
        self.sessions.append(sess)
        try:
            yield cast("AsyncSession", sess)
            await sess.commit()
        except BaseException:
            await sess.rollback()
            raise


class _StubCipher:
    def encrypt(self, plaintext: str) -> str:
        return f"enc:{plaintext}"

    def decrypt(self, ciphertext: str) -> str:
        return ciphertext.removeprefix("enc:")


class _RecordedCalls:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[object, ...], dict[str, object]]] = []

    def record(self, name: str, *args: object, **kwargs: object) -> None:
        self.calls.append((name, args, dict(kwargs)))


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_read_delegates_without_mutating_transaction() -> None:
    stub_provider = _StubProvider()
    provider = cast("DatabaseProvider", stub_provider)

    async def _query(_session: AsyncSession) -> str:
        return "ok"

    assert await run_db_read(provider, _query) == "ok"
    assert len(stub_provider.sessions) == 1
    assert stub_provider.sessions[0].committed is False
    assert stub_provider.sessions[0].rolled_back is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_commits_on_ok() -> None:
    stub_provider = _StubProvider()
    provider = cast("DatabaseProvider", stub_provider)

    async def _write(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.ok(42)

    res = await run_db_write_result(provider, _write)
    assert res.is_ok and res.unwrap() == 42
    assert stub_provider.sessions[0].committed is True
    assert stub_provider.sessions[0].rolled_back is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_rolls_back_on_err() -> None:
    stub_provider = _StubProvider()
    provider = cast("DatabaseProvider", stub_provider)

    async def _write(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.fail(
            ConflictError(
                code="CONFLICT",
                message="duplicate",
                remediation_hint="retry",
            )
        )

    res = await run_db_write_result(provider, _write)
    assert res.is_err
    assert stub_provider.sessions[0].committed is False
    assert stub_provider.sessions[0].rolled_back is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_rolls_back_on_exception() -> None:
    stub_provider = _StubProvider()
    provider = cast("DatabaseProvider", stub_provider)

    async def _boom(_session: AsyncSession) -> Result[int, DomainError]:
        raise RuntimeError("db lost")

    with pytest.raises(RuntimeError, match="db lost"):
        await run_db_write_result(provider, _boom)

    assert stub_provider.sessions[0].committed is False
    assert stub_provider.sessions[0].rolled_back is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_meter_asset_provider_repository_delegates_all_operations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded = _RecordedCalls()
    asset = cast("MeterAsset", object())
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)

    class _FakeRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
            recorded.record("get_current_by_serial", meter_serial)
            return asset

        async def get_current_by_serials(
            self, meter_serials: Sequence[str]
        ) -> Mapping[str, MeterAsset]:
            recorded.record("get_current_by_serials", tuple(meter_serials))
            return {"M-1": asset}

        async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
            recorded.record("get_effective_at", meter_serial, at_utc)
            return asset

        async def upsert_scd2(self, item: MeterAsset) -> Result[MeterAsset, DomainError]:
            recorded.record("upsert_scd2", item)
            return Result.ok(item)

        async def list_vee_snapshots_by_serials(
            self, meter_serials: Sequence[str]
        ) -> Sequence[MeterAssetVeeSnapshot]:
            recorded.record("list_vee_snapshots_by_serials", tuple(meter_serials))
            return ()

        async def get_current_topology_by_serials(
            self, meter_serials: Sequence[str]
        ) -> Mapping[str, MeterTopologySnapshot]:
            recorded.record("get_current_topology_by_serials", tuple(meter_serials))
            return {}

    monkeypatch.setattr(dpr, "SqlAlchemyMeterAssetRepository", _FakeRepo)
    stub_provider = _StubProvider()
    repo = DatabaseProviderMeterAssetRepository(cast("DatabaseProvider", stub_provider))

    assert await repo.get_current_by_serial("M-1") is asset
    assert await repo.get_current_by_serials(["M-1"]) == {"M-1": asset}
    assert await repo.get_effective_at("M-1", now) is asset
    assert (await repo.upsert_scd2(asset)).is_ok
    assert await repo.list_vee_snapshots_by_serials(["M-1"]) == ()
    assert await repo.get_current_topology_by_serials(["M-1"]) == {}

    assert [name for name, _, _ in recorded.calls] == [
        "get_current_by_serial",
        "get_current_by_serials",
        "get_effective_at",
        "upsert_scd2",
        "list_vee_snapshots_by_serials",
        "get_current_topology_by_serials",
    ]
    assert len(stub_provider.sessions) == 6
    assert stub_provider.sessions[3].committed is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_meter_event_provider_repository_delegates_all_operations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded = _RecordedCalls()
    event = cast("MeterEvent", object())
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)

    class _FakeRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_by_external_id(self, external_event_id: str) -> MeterEvent | None:
            recorded.record("get_by_external_id", external_event_id)
            return event

        async def bulk_upsert(
            self, records: Sequence[MeterEvent]
        ) -> Result[tuple[MeterEvent, ...], DomainError]:
            recorded.record("bulk_upsert", len(records))
            return Result.ok(tuple(records))

        async def claim_overdue_open_events(
            self, **kwargs: object
        ) -> Result[tuple[MeterEvent, ...], DomainError]:
            recorded.record("claim_overdue_open_events", **kwargs)
            return Result.ok((event,))

        async def confirm_escalated(self, **kwargs: object) -> Result[int, DomainError]:
            recorded.record("confirm_escalated", **kwargs)
            return Result.ok(1)

        async def release_escalation_claim(self, **kwargs: object) -> Result[int, DomainError]:
            recorded.record("release_escalation_claim", **kwargs)
            return Result.ok(1)

        async def mark_resolved(self, **kwargs: object) -> Result[MeterEvent, DomainError]:
            recorded.record("mark_resolved", **kwargs)
            return Result.ok(event)

        async def list_open_event_meter_serials(
            self,
            meter_serials: Sequence[str],
            *,
            event_category: MeterEventCategory | None = None,
        ) -> frozenset[str]:
            recorded.record(
                "list_open_event_meter_serials",
                tuple(meter_serials),
                event_category=event_category,
            )
            return frozenset({"MTR-1"})

    monkeypatch.setattr(dpr, "SqlAlchemyMeterEventRepository", _FakeRepo)
    stub_provider = _StubProvider()
    repo = DatabaseProviderMeterEventRepository(cast("DatabaseProvider", stub_provider))

    assert await repo.get_by_external_id("EXT-1") is event
    assert (await repo.bulk_upsert([event])).is_ok
    assert (
        await repo.claim_overdue_open_events(
            older_than_utc=now,
            escalation_workflow_id="wf-1",
            now_utc=now,
            lease_expires_at_utc=now,
            event_category=MeterEventCategory.OUTAGE,
            limit=10,
        )
    ).is_ok
    assert (
        await repo.confirm_escalated(
            event_ids=["ig_mev_1"],
            escalation_workflow_id="wf-1",
            escalated_at_utc=now,
        )
    ).unwrap() == 1
    assert (
        await repo.release_escalation_claim(
            event_ids=["ig_mev_1"],
            escalation_workflow_id="wf-1",
        )
    ).unwrap() == 1
    assert (
        await repo.mark_resolved(external_event_id="EXT-1", resolved_at_utc=now)
    ).unwrap() is event
    assert await repo.list_open_event_meter_serials(
        ["MTR-1"], event_category=MeterEventCategory.OUTAGE
    ) == frozenset({"MTR-1"})
    assert len(recorded.calls) == 7
    assert stub_provider.sessions[0].committed is False
    assert all(sess.committed for sess in stub_provider.sessions[1:6])
    assert stub_provider.sessions[6].committed is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_extraction_job_provider_repository_delegates_all_operations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded = _RecordedCalls()
    job = cast("ExtractionJob", object())
    slc = cast("ExtractionSlice", object())
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)

    class _FakeRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def save_job(self, item: ExtractionJob) -> Result[ExtractionJob, DomainError]:
            recorded.record("save_job", item)
            return Result.ok(item)

        async def get_job_by_id(self, job_id: str) -> ExtractionJob | None:
            recorded.record("get_job_by_id", job_id)
            return job

        async def get_job_by_correlation_id(self, correlation_id: str) -> ExtractionJob | None:
            recorded.record("get_job_by_correlation_id", correlation_id)
            return job

        async def list_slices_by_job_id(self, job_id: str) -> Sequence[ExtractionSlice]:
            recorded.record("list_slices_by_job_id", job_id)
            return (slc,)

        async def get_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
            recorded.record("get_slice_by_id", slice_id)
            return slc

        async def save_slices(
            self, slices: Sequence[ExtractionSlice]
        ) -> Result[tuple[ExtractionSlice, ...], DomainError]:
            recorded.record("save_slices", len(slices))
            return Result.ok(tuple(slices))

        async def update_slice_status(
            self, **kwargs: object
        ) -> Result[ExtractionSlice, DomainError]:
            recorded.record("update_slice_status", **kwargs)
            return Result.ok(slc)

        async def find_open_slices_for_window(self, **kwargs: object) -> Sequence[ExtractionSlice]:
            recorded.record("find_open_slices_for_window", **kwargs)
            return (slc,)

    monkeypatch.setattr(dpr, "SqlAlchemyExtractionJobRepository", _FakeRepo)
    stub_provider = _StubProvider()
    repo = DatabaseProviderExtractionJobRepository(cast("DatabaseProvider", stub_provider))

    assert (await repo.save_job(job)).is_ok
    assert await repo.get_job_by_id("job-1") is job
    assert await repo.get_job_by_correlation_id("corr-1") is job
    assert await repo.list_slices_by_job_id("job-1") == (slc,)
    assert await repo.get_slice_by_id("slc-1") is slc
    assert (await repo.save_slices([slc])).is_ok
    assert (
        await repo.update_slice_status(slice_id="slc-1", status=ExtractionSliceStatus.DELIVERED)
    ).is_ok
    assert await repo.find_open_slices_for_window(
        hes_vendor="itron",
        hes_endpoint_key="ep-1",
        window_start_utc=now,
        window_end_utc=now,
    ) == (slc,)
    assert len(recorded.calls) == 8


@pytest.mark.unit
@pytest.mark.asyncio
async def test_gem_delivery_ledger_provider_repositories_delegate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded = _RecordedCalls()
    entry = cast("GlobalEntityMapEntry", object())
    ledger = cast("DeliveryLedgerEntry", object())
    claim = cast("DeliveryClaimResult", object())
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)

    class _FakeGemRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def resolve_canonical_id(self, **kwargs: object) -> GlobalEntityMapEntry | None:
            recorded.record("resolve_canonical_id", **kwargs)
            return entry

        async def resolve_external_id(self, **kwargs: object) -> GlobalEntityMapEntry | None:
            recorded.record("resolve_external_id", **kwargs)
            return entry

        async def list_for_canonical(self, **kwargs: object) -> Sequence[GlobalEntityMapEntry]:
            recorded.record("list_for_canonical", **kwargs)
            return (entry,)

        async def upsert(
            self, item: GlobalEntityMapEntry
        ) -> Result[GlobalEntityMapEntry, DomainError]:
            recorded.record("gem_upsert", item)
            return Result.ok(item)

        async def reassign_external_id(
            self, **kwargs: object
        ) -> Result[GlobalEntityMapEntry, DomainError]:
            recorded.record("reassign_external_id", **kwargs)
            return Result.ok(entry)

    class _FakeLedgerRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
            recorded.record("ledger_get_by_id", delivery_id)
            return ledger

        async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
            recorded.record("ledger_get_by_idempotency_key", idempotency_key)
            return ledger

        async def list_by_source_ref(self, **kwargs: object) -> Sequence[DeliveryLedgerEntry]:
            recorded.record("ledger_list_by_source_ref", **kwargs)
            return (ledger,)

        async def claim_in_flight(
            self, item: DeliveryLedgerEntry, *, now_utc: datetime | None = None
        ) -> Result[DeliveryClaimResult, DomainError]:
            recorded.record("claim_in_flight", item, now_utc=now_utc)
            return Result.ok(claim)

        async def update_final(
            self, item: DeliveryLedgerEntry
        ) -> Result[DeliveryLedgerEntry, DomainError]:
            recorded.record("update_final", item)
            return Result.ok(item)

    monkeypatch.setattr(entity_map_adapters, "SqlAlchemyGlobalEntityMapRepository", _FakeGemRepo)
    monkeypatch.setattr(
        delivery_ledger_adapters, "SqlAlchemyDeliveryLedgerRepository", _FakeLedgerRepo
    )
    stub_provider = _StubProvider()
    provider = cast("DatabaseProvider", stub_provider)

    gem_repo = DatabaseProviderGlobalEntityMapRepository(provider)
    assert (
        await gem_repo.resolve_canonical_id(
            entity_type=GemEntityType.METER_ASSET,
            external_system="sap",
            external_id="EXT-1",
        )
        is entry
    )
    assert (
        await gem_repo.resolve_external_id(
            entity_type=GemEntityType.METER_ASSET,
            canonical_id="ig_mtr_1",
            external_system="sap",
        )
        is entry
    )
    assert await gem_repo.list_for_canonical(
        entity_type=GemEntityType.METER_ASSET,
        canonical_id="ig_mtr_1",
    ) == (entry,)
    assert (await gem_repo.upsert(entry)).is_ok
    assert (
        await gem_repo.reassign_external_id(
            entity_type=GemEntityType.METER_ASSET,
            canonical_id="ig_mtr_1",
            external_system="sap",
            new_external_id="EXT-2",
            updated_at_utc=now,
        )
    ).is_ok

    ledger_repo = DatabaseProviderDeliveryLedgerRepository(provider)
    assert await ledger_repo.get_by_id("ig_dlv_1") is ledger
    assert await ledger_repo.get_by_idempotency_key("idem-1") is ledger
    assert await ledger_repo.list_by_source_ref(
        source_ref_type=DeliverySourceRefType.METER_EVENT,
        source_ref_id="ig_mev_1",
    ) == (ledger,)
    assert (await ledger_repo.claim_in_flight(ledger, now_utc=now)).unwrap() is claim
    assert (await ledger_repo.update_final(ledger)).unwrap() is ledger
    assert len(recorded.calls) == 10


@pytest.mark.unit
@pytest.mark.asyncio
async def test_transactional_sync_provider_repositories_delegate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded = _RecordedCalls()
    so = cast("ServiceOrder", object())
    wo = cast("WorkOrder", object())
    bm = cast("BatchManifest", object())
    sr = cast("SyncRun", object())
    tok = cast("OAuth2TokenRecord", object())

    class _FakeServiceOrderRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_by_id(self, order_id: str) -> ServiceOrder | None:
            recorded.record("so_get_by_id", order_id)
            return so

        async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None:
            recorded.record("so_get_by_external_id", external_order_id)
            return so

        async def upsert(self, item: ServiceOrder) -> Result[ServiceOrder, DomainError]:
            recorded.record("so_upsert", item)
            return Result.ok(item)

    class _FakeWorkOrderRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_by_id(self, work_order_id: str) -> WorkOrder | None:
            recorded.record("wo_get_by_id", work_order_id)
            return wo

        async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None:
            recorded.record("wo_get_by_external_id", external_work_order_id)
            return wo

        async def upsert(self, item: WorkOrder) -> Result[WorkOrder, DomainError]:
            recorded.record("wo_upsert", item)
            return Result.ok(item)

    class _FakeBatchManifestRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_by_id(self, batch_id: str) -> BatchManifest | None:
            recorded.record("bm_get_by_id", batch_id)
            return bm

        async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None:
            recorded.record("bm_get_by_sha", bronze_sha256)
            return bm

        async def save(self, item: BatchManifest) -> Result[BatchManifest, DomainError]:
            recorded.record("bm_save", item)
            return Result.ok(item)

    class _FakeSyncRunRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def list_runs_by_entity(
            self, connection_entity_id: str, *, limit: int = 50, offset: int = 0
        ) -> tuple[SyncRun, ...]:
            recorded.record("sr_list_by_entity", connection_entity_id, limit=limit, offset=offset)
            return (sr,)

    class _FakeOAuth2Repo:
        def __init__(self, _session: AsyncSession, *, cipher: TokenCipherPort) -> None:
            recorded.record("oauth_init", cipher)

        async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
            recorded.record("oauth_get_token", connection_id)
            return tok

        async def refresh_under_lock(
            self,
            connection_id: str,
            refresher: Callable[
                [OAuth2TokenRecord | None], Awaitable[Result[OAuth2TokenRecord, DomainError]]
            ],
        ) -> Result[OAuth2TokenRecord, DomainError]:
            recorded.record("oauth_refresh_under_lock", connection_id)
            return await refresher(tok)

        async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
            recorded.record("oauth_delete_token", connection_id)
            return Result.ok(True)

    monkeypatch.setattr(dpr, "SqlAlchemyServiceOrderRepository", _FakeServiceOrderRepo)
    monkeypatch.setattr(dpr, "SqlAlchemyWorkOrderRepository", _FakeWorkOrderRepo)
    monkeypatch.setattr(dpr, "SqlAlchemyBatchManifestRepository", _FakeBatchManifestRepo)
    monkeypatch.setattr(connections_adapters, "SqlAlchemySyncRunRepository", _FakeSyncRunRepo)
    monkeypatch.setattr(connections_adapters, "SqlAlchemyOAuth2TokenRepository", _FakeOAuth2Repo)
    provider = cast("DatabaseProvider", _StubProvider())

    so_repo = DatabaseProviderServiceOrderRepository(provider)
    assert await so_repo.get_by_id("so-1") is so
    assert await so_repo.get_by_external_id("ext-so-1") is so
    assert (await so_repo.upsert(so)).unwrap() is so

    wo_repo = DatabaseProviderWorkOrderRepository(provider)
    assert await wo_repo.get_by_id("wo-1") is wo
    assert await wo_repo.get_by_external_id("ext-wo-1") is wo
    assert (await wo_repo.upsert(wo)).unwrap() is wo

    bm_repo = DatabaseProviderBatchManifestRepository(provider)
    assert await bm_repo.get_by_id("bm-1") is bm
    assert await bm_repo.get_by_bronze_sha256("sha-1") is bm
    assert (await bm_repo.save(bm)).unwrap() is bm

    sr_repo = DatabaseProviderSyncRunRepository(provider)
    assert await sr_repo.list_runs_by_entity("ent-1", limit=10, offset=5) == (sr,)

    oauth_repo = DatabaseProviderOAuth2TokenRepository(
        provider, cipher=cast("TokenCipherPort", _StubCipher())
    )
    assert await oauth_repo.get_token("con-1") is tok

    async def _refresher(
        current: OAuth2TokenRecord | None,
    ) -> Result[OAuth2TokenRecord, DomainError]:
        assert current is tok
        return Result.ok(tok)

    assert (await oauth_repo.refresh_under_lock("con-1", _refresher)).unwrap() is tok
    assert (await oauth_repo.delete_token("con-1")).unwrap() is True
    assert len(recorded.calls) == 16


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cim_master_data_provider_repositories_delegate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded = _RecordedCalls()
    consumer = cast("Consumer", object())
    premise = cast("Premise", object())
    service_point = cast("ServicePoint", object())
    binding = cast("MeterHesBinding", object())
    topology = cast("GridTopology", object())

    class _FakeConsumerRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_by_id(self, consumer_id: str) -> Consumer | None:
            recorded.record("con_get_by_id", consumer_id)
            return consumer

        async def get_by_account_number(self, account_number: str) -> Consumer | None:
            recorded.record("con_get_by_account", account_number)
            return consumer

        async def upsert(self, item: Consumer) -> Result[Consumer, DomainError]:
            recorded.record("con_upsert", item)
            return Result.ok(item)

    class _FakePremiseRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_by_id(self, premise_id: str) -> Premise | None:
            recorded.record("prm_get_by_id", premise_id)
            return premise

        async def get_by_code(self, premise_code: str) -> Premise | None:
            recorded.record("prm_get_by_code", premise_code)
            return premise

        async def upsert(self, item: Premise) -> Result[Premise, DomainError]:
            recorded.record("prm_upsert", item)
            return Result.ok(item)

    class _FakeServicePointRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
            recorded.record("sp_get_by_id", service_point_id)
            return service_point

        async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
            recorded.record("sp_get_by_code", service_point_code)
            return service_point

        async def upsert(self, item: ServicePoint) -> Result[ServicePoint, DomainError]:
            recorded.record("sp_upsert", item)
            return Result.ok(item)

    class _FakeBindingRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None:
            recorded.record("bind_get_by_serial", meter_serial)
            return binding

        async def get_by_serials(
            self, meter_serials: Sequence[str]
        ) -> Mapping[str, MeterHesBinding]:
            recorded.record("bind_get_by_serials", tuple(meter_serials))
            return {"M-1": binding}

        async def list_by_hes(
            self,
            hes_vendor: str,
            hes_endpoint_key: str | None = None,
            *,
            limit: int = 5000,
            after_id: str | None = None,
        ) -> Sequence[MeterHesBinding]:
            recorded.record(
                "bind_list_by_hes",
                hes_vendor,
                hes_endpoint_key,
                limit=limit,
                after_id=after_id,
            )
            return (binding,)

        async def upsert(self, item: MeterHesBinding) -> Result[MeterHesBinding, DomainError]:
            recorded.record("bind_upsert", item)
            return Result.ok(item)

    class _FakeTopologyRepo:
        def __init__(self, _session: AsyncSession) -> None:
            pass

        async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
            recorded.record("topo_get_by_sp", service_point_code)
            return topology

        async def upsert(self, item: GridTopology) -> Result[GridTopology, DomainError]:
            recorded.record("topo_upsert", item)
            return Result.ok(item)

    monkeypatch.setattr(dpr, "SqlAlchemyConsumerRepository", _FakeConsumerRepo)
    monkeypatch.setattr(dpr, "SqlAlchemyPremiseRepository", _FakePremiseRepo)
    monkeypatch.setattr(dpr, "SqlAlchemyServicePointRepository", _FakeServicePointRepo)
    monkeypatch.setattr(dpr, "SqlAlchemyMeterHesBindingRepository", _FakeBindingRepo)
    monkeypatch.setattr(dpr, "SqlAlchemyGridTopologyRepository", _FakeTopologyRepo)
    provider = cast("DatabaseProvider", _StubProvider())

    c_repo = DatabaseProviderConsumerRepository(provider)
    assert await c_repo.get_by_id("c-1") is consumer
    assert await c_repo.get_by_account_number("ACC-1") is consumer
    assert (await c_repo.upsert(consumer)).unwrap() is consumer

    p_repo = DatabaseProviderPremiseRepository(provider)
    assert await p_repo.get_by_id("p-1") is premise
    assert await p_repo.get_by_code("PRM-1") is premise
    assert (await p_repo.upsert(premise)).unwrap() is premise

    sp_repo = DatabaseProviderServicePointRepository(provider)
    assert await sp_repo.get_by_id("sp-1") is service_point
    assert await sp_repo.get_by_code("SP-1") is service_point
    assert (await sp_repo.upsert(service_point)).unwrap() is service_point

    b_repo = DatabaseProviderMeterHesBindingRepository(provider)
    assert await b_repo.get_by_serial("M-1") is binding
    assert await b_repo.get_by_serials(["M-1"]) == {"M-1": binding}
    assert await b_repo.list_by_hes("itron", "ep-1", limit=100, after_id="a") == (binding,)
    assert (await b_repo.upsert(binding)).unwrap() is binding

    t_repo = DatabaseProviderGridTopologyRepository(provider)
    assert await t_repo.get_by_service_point_code("SP-1") is topology
    assert (await t_repo.upsert(topology)).unwrap() is topology
    assert len(recorded.calls) == 15
