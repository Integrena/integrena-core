"""Layer-1 in-memory Temporal client and connection fakes for adapter unit tests."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import cast

from temporalio.client import Client

from api.adapters import TemporalOpsAdapter
from connections import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
)
from seedwork import DomainError, Result
from temporal import TemporalConnectionConfig


@dataclass
class StubWorkflowHandle:
    """In-memory Temporal workflow handle stub supporting query and signal calls."""

    workflow_id: str
    query_result: object = None
    query_exc: BaseException | None = None
    signal_exc: BaseException | None = None
    queries: list[str] = field(default_factory=list)
    signals: list[tuple[str, object]] = field(default_factory=list)

    async def query(self, query_name: str) -> object:
        self.queries.append(query_name)
        if self.query_exc is not None:
            raise self.query_exc
        return self.query_result

    async def signal(self, signal_name: str, payload: object) -> None:
        self.signals.append((signal_name, payload))
        if self.signal_exc is not None:
            raise self.signal_exc


class StubTemporalClient:
    """In-memory Temporal client stub capturing started workflows and handle calls."""

    def __init__(self) -> None:
        self.handles: dict[str, StubWorkflowHandle] = {}
        self.started: list[tuple[str, object, str, str]] = []
        self.start_exc: BaseException | None = None

    def get_workflow_handle(self, workflow_id: str) -> StubWorkflowHandle:
        if workflow_id not in self.handles:
            self.handles[workflow_id] = StubWorkflowHandle(workflow_id=workflow_id)
        return self.handles[workflow_id]

    async def start_workflow(
        self,
        workflow: str,
        arg: object,
        *,
        id: str,
        task_queue: str,
        id_reuse_policy: object = None,
    ) -> StubWorkflowHandle:
        _ = id_reuse_policy
        if self.start_exc is not None:
            raise self.start_exc
        self.started.append((workflow, arg, id, task_queue))
        return StubWorkflowHandle(workflow_id=id)


def adapter_with_stub(
    client: StubTemporalClient,
    *,
    replay_workflow_name: str | None = "platform.ReplayWorkflow",
    sync_workflow_name: str | None = "platform.ConnectionEntitySyncWorkflow",
) -> TemporalOpsAdapter:
    """Construct a TemporalOpsAdapter wired to an in-memory StubTemporalClient."""

    async def _connect(_cfg: TemporalConnectionConfig) -> Client:
        return cast("Client", client)

    return TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        replay_workflow_name=replay_workflow_name,
        connection_entity_sync_workflow_name=sync_workflow_name,
        client_connector=_connect,
    )


class StubSingleConnectionRepo(ConnectionRepositoryPort):
    """Minimal single-connection repository fake for certificate health adapter tests."""

    def __init__(self, spec: ConnectionSpec) -> None:
        self._spec = spec

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return (self._spec,)

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._spec if self._spec.id == connection_id else None

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return self._spec if self._spec.slug == slug else None

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        _ = connection_id
        return Result.ok(True)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        _ = connection_id
        return ()

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return ()

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        _ = entity_id
        return None

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        _ = (entity_id, checkpoint_cursor, records_synced_delta, synced_at_utc)
        raise NotImplementedError

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        _ = entity_id
        return Result.ok(True)
