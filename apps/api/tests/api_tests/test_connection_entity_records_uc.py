"""Focused SRP unit tests for connection-scoped Data Explorer use cases and registry forwarding."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

import pytest

from api.application.data_explorer import (
    CanonicalEntitySpec,
    ColumnDataType,
    DataRecordFieldDto,
    DataRecordRowDto,
    EntityColumnSpec,
    EntityHandlerRegistry,
    EntityListContext,
    EntityListPage,
    EntityStorageTier,
    GetConnectionEntityRecordDetailQuery,
    GetConnectionEntityRecordDetailUseCase,
    ListConnectionEntityRecordsQuery,
    ListConnectionEntityRecordsUseCase,
    resolve_connection_entity_target,
)
from api.ports import DataExplorerEntityKey, OpsStorePort, PiiVisibilityMode, RecordDetailSnapshot
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    PlatformConnectionCategory,
    SyncMode,
)
from energy_canonical import CanonicalSyncEntityType, ConnectionCategory, Premise
from seedwork import DomainError, Result

from ._fakes import InMemoryOpsStore

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _StubEntityHandler:
    def __init__(self, spec: CanonicalEntitySpec, *, source_connection_id: str) -> None:
        self._spec = spec
        self._source_connection_id = source_connection_id
        self.list_calls = 0
        self.detail_calls = 0

    @property
    def spec(self) -> CanonicalEntitySpec:
        return self._spec

    @property
    def supports_detail(self) -> bool:
        return True

    async def list_records(self, ctx: EntityListContext) -> Result[EntityListPage, DomainError]:
        _ = ctx
        self.list_calls += 1
        row = DataRecordRowDto(fields=(DataRecordFieldDto(key="id", value="rec-1"),))
        return Result.ok(EntityListPage(total_count=1, rows=(row,)))

    def serialize_detail(
        self,
        snapshot: RecordDetailSnapshot,
        *,
        visibility_mode: PiiVisibilityMode,
    ) -> DataRecordRowDto:
        self.detail_calls += 1
        return DataRecordRowDto(
            fields=(
                DataRecordFieldDto(key="id", value=snapshot.record_id),
                DataRecordFieldDto(key="mode", value=visibility_mode.value),
            )
        )

    def extract_source_connection_id(self, snapshot: RecordDetailSnapshot) -> str | None:
        _ = snapshot
        return self._source_connection_id


def _make_single_conn_repo(
    *,
    slug: str,
    category: str = PlatformConnectionCategory.GENERIC,
    canonical_type: str = CanonicalSyncEntityType.CONSUMER.value,
) -> tuple[ConnectionSpec, ConnectionEntityConfig, ConnectionRepositoryPort]:
    conn = ConnectionSpec.create(
        slug=slug,
        name=slug.upper(),
        category=category,
        vendor="generic",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://crm.example.com",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_NOW,
    ).unwrap()
    entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="customers",
        canonical_entity_type=canonical_type,
        is_enabled=True,
        sync_mode=SyncMode.MANUAL,
        now_utc=_NOW,
    ).unwrap()

    class _SingleRepo:
        async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
            return conn if connection_id == conn.id else None

        async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
            return entity if entity_id == entity.id else None

    return conn, entity, cast("ConnectionRepositoryPort", _SingleRepo())


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_entity_records_use_cases_resolve_target_when_omitted() -> None:
    conn, entity, conn_repo = _make_single_conn_repo(
        slug="lg-hes-east",
        category=ConnectionCategory.HES,
        canonical_type=CanonicalSyncEntityType.PREMISE.value,
    )
    premise = Premise.create(
        premise_code="PRM-SCOPED",
        source_connection_id=conn.id,
    ).unwrap()
    ops_store = InMemoryOpsStore(premises=(premise,))

    list_uc = ListConnectionEntityRecordsUseCase(
        ops_store=cast("OpsStorePort", ops_store),
        connection_repo=conn_repo,
    )
    list_res = await list_uc.execute(
        ListConnectionEntityRecordsQuery(connection_id=conn.id, entity_id=entity.id)
    )
    assert list_res.is_ok
    assert list_res.unwrap().total_count == 1

    missing_list_res = await list_uc.execute(
        ListConnectionEntityRecordsQuery(connection_id="ig_con_missing", entity_id=entity.id)
    )
    assert missing_list_res.is_err

    detail_uc = GetConnectionEntityRecordDetailUseCase(
        ops_store=cast("OpsStorePort", ops_store),
        connection_repo=conn_repo,
    )
    detail_res = await detail_uc.execute(
        GetConnectionEntityRecordDetailQuery(
            connection_id=conn.id,
            entity_id=entity.id,
            record_id=premise.id,
        )
    )
    assert detail_res.is_ok

    missing_detail_res = await detail_uc.execute(
        GetConnectionEntityRecordDetailQuery(
            connection_id="ig_con_missing",
            entity_id=entity.id,
            record_id=premise.id,
        )
    )
    assert missing_detail_res.is_err


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_entity_records_forwards_injected_registry() -> None:
    conn, entity, repo = _make_single_conn_repo(slug="crm-custom")
    spec = CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.CONSUMERS,
        label="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        primary_key="id",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=False,
        columns=(EntityColumnSpec("id", "ID", ColumnDataType.STRING, primary=True),),
    )
    handler = _StubEntityHandler(spec, source_connection_id=conn.id)
    registry = EntityHandlerRegistry((handler,))

    target_res = await resolve_connection_entity_target(
        connection_repo=repo,
        connection_id=conn.id,
        entity_id=entity.id,
        registry=registry,
    )
    assert target_res.is_ok

    res = await ListConnectionEntityRecordsUseCase(
        ops_store=cast("OpsStorePort", InMemoryOpsStore()),
        connection_repo=repo,
        registry=registry,
    ).execute(ListConnectionEntityRecordsQuery(connection_id=conn.id, entity_id=entity.id))
    assert res.is_ok
    assert handler.list_calls == 1
    assert res.unwrap().total_count == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_entity_record_detail_forwards_injected_registry() -> None:
    conn, entity, repo = _make_single_conn_repo(slug="crm-detail")
    spec = CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.CONSUMERS,
        label="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        primary_key="id",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=False,
        columns=(EntityColumnSpec("id", "ID", ColumnDataType.STRING, primary=True),),
    )
    handler = _StubEntityHandler(spec, source_connection_id=conn.id)
    registry = EntityHandlerRegistry((handler,))

    class _DetailOpsStore(InMemoryOpsStore):
        async def get_record_detail_snapshot(
            self, *, entity_type: str, record_id: str
        ) -> RecordDetailSnapshot | None:
            return RecordDetailSnapshot(entity_type=entity_type, record_id=record_id)

    res = await GetConnectionEntityRecordDetailUseCase(
        ops_store=cast("OpsStorePort", _DetailOpsStore()),
        connection_repo=repo,
        registry=registry,
    ).execute(
        GetConnectionEntityRecordDetailQuery(
            connection_id=conn.id,
            entity_id=entity.id,
            record_id="rec-42",
        )
    )
    assert res.is_ok
    assert handler.detail_calls == 1
    assert res.unwrap().record_id == "rec-42"
