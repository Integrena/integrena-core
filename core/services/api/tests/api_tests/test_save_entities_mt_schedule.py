"""Unit tests for SaveConnectionEntitiesUseCase + TemporalOpsAdapter MT schedule prefixing."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import cast

import pytest
from temporalio.client import Client, Schedule, ScheduleHandle

from api.adapters import TemporalOpsAdapter
from api.application.connections import (
    SaveConnectionEntitiesCommand,
    SaveConnectionEntitiesUseCase,
    UpsertConnectionEntityInput,
)
from connections import ConnectionProtocol, ConnectionSpec, PlatformConnectionCategory, SyncMode
from sharding.application.workflow_scope import PrefixTenantWorkflowScope
from sharding.domain.context import TenantContext, bound_tenant_context
from temporal import TemporalConnectionConfig

from ._connection_test_fakes import InMemoryConnectionRepo
from ._fakes import InMemoryPlatformOpsStore
from ._mt_test_fakes import mt_operator


@dataclass
class _FakeScheduleHandle:
    schedule_id: str
    deleted: list[str]

    async def delete(self) -> None:
        self.deleted.append(self.schedule_id)


@dataclass
class _FakeScheduleClient:
    upserted: list[str] = field(default_factory=list)
    deleted: list[str] = field(default_factory=list)

    async def create_schedule(
        self,
        schedule_id: str,
        schedule: Schedule,
        *,
        memo: dict[str, object] | None = None,
    ) -> ScheduleHandle:
        _ = (schedule, memo)
        self.upserted.append(schedule_id)
        return cast("ScheduleHandle", _FakeScheduleHandle(schedule_id, self.deleted))

    def get_schedule_handle(self, schedule_id: str) -> ScheduleHandle:
        return cast("ScheduleHandle", _FakeScheduleHandle(schedule_id, self.deleted))


@pytest.mark.unit
@pytest.mark.asyncio
async def test_save_entities_persists_scoped_schedule_id_and_deletes_via_mt_ops() -> None:
    repo = InMemoryConnectionRepo()
    ops_store = InMemoryPlatformOpsStore()
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    conn = ConnectionSpec.create(
        slug="erp-mt",
        name="ERP MT",
        category=PlatformConnectionCategory.GENERIC,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://erp.example.com",
        now_utc=now,
    ).unwrap()
    await repo.save_connection(conn)

    stub_client = _FakeScheduleClient()

    async def _connect(_cfg: TemporalConnectionConfig) -> Client:
        return cast("Client", stub_client)

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        connection_entity_sync_workflow_name="ConnectionEntitySyncWorkflow",
        client_connector=_connect,
        workflow_scope=PrefixTenantWorkflowScope(),
    )
    use_case = SaveConnectionEntitiesUseCase(
        connection_repo=repo,
        sync_orchestrator=adapter,
        ops_store=ops_store,
        supported_entity_types=frozenset({"METERS"}),
        clock=lambda: now,
    )
    op = mt_operator("tenant-a")

    with bound_tenant_context(TenantContext(tenant_id="tenant-a", app_slug="platform")):
        created_res = await use_case.execute(
            SaveConnectionEntitiesCommand(
                connection_id=conn.id,
                entities=(
                    UpsertConnectionEntityInput(
                        source_entity_name="Meters",
                        canonical_entity_type="METERS",
                        is_enabled=True,
                        sync_mode=SyncMode.SCHEDULED,
                        schedule_interval="15m",
                    ),
                ),
            ),
            operator=op,
        )
        assert created_res.is_ok
        created_entity = created_res.unwrap()[0]
        expected_sched_id = f"tenant-a:sync-sched-{conn.id}-{created_entity.id}"
        assert created_entity.temporal_schedule_id == expected_sched_id
        assert stub_client.upserted == [expected_sched_id]

        # Re-saving as MANUAL clears & deletes using the same tenant-prefixed schedule ID.
        cleared_res = await use_case.execute(
            SaveConnectionEntitiesCommand(
                connection_id=conn.id,
                entities=(
                    UpsertConnectionEntityInput(
                        source_entity_name="Meters",
                        canonical_entity_type="METERS",
                        is_enabled=True,
                        sync_mode=SyncMode.MANUAL,
                    ),
                ),
            ),
            operator=op,
        )
        assert cleared_res.is_ok
        assert cleared_res.unwrap()[0].temporal_schedule_id is None
        assert stub_client.deleted == [expected_sched_id]
