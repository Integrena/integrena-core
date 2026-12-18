"""Shared Layer-1 in-memory fakes for apps/api tests (zero vertical solution imports)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from api import (
    ApiRuntime,
    OpsPage,
    PipelineWithLiveMetricsDto,
    PlatformOpsStorePort,
    WorkflowPipelineContext,
)
from audit import OperatorAuditEntry, RawEventAudit
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from http_api import ApiPluginRuntimeExtensions, extract_workflow_correlation_id
from plugins.api import ApiPluginBundle
from replay import (
    ExecuteReplayCommandDTO,
    ReplayExecutionResultDTO,
    ReplayPreviewRequestDTO,
    ReplayPreviewResponseDTO,
    ReplayStatus,
    StageReplayProcessorPort,
)
from seedwork import DomainError, Result

from ._oidc_harness import OidcTestHarness, _PublicDnsResolver
from ._storage_test_fakes import FakeObjectStorage


class InMemoryPlatformOpsStore(PlatformOpsStorePort):
    """Typed Layer-1 in-memory operational store implementing PlatformOpsStorePort."""

    def __init__(
        self,
        *,
        deliveries: Sequence[DeliveryLedgerEntry] = (),
        raw_events: Sequence[RawEventAudit] = (),
        healthy_ping: bool = True,
    ) -> None:
        self.deliveries: dict[str, DeliveryLedgerEntry] = {d.id: d for d in deliveries}
        self.raw_events: dict[str, RawEventAudit] = {r.id: r for r in raw_events}
        self.audit_entries: list[OperatorAuditEntry] = []
        self.healthy_ping = healthy_ping

    async def ping(self) -> bool:
        return self.healthy_ping

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeliveryLedgerEntry]:
        items = list(self.deliveries.values())
        if target_system:
            target = target_system.strip().lower()
            items = [d for d in items if d.target_system.lower() == target]
        if status is not None:
            st = status.value if isinstance(status, DeliveryStatus) else status.strip().upper()
            items = [d for d in items if d.status.value == st]
        if correlation_id:
            items = [d for d in items if d.correlation_id == correlation_id.strip()]
        if external_ack_id:
            items = [d for d in items if d.external_ack_id == external_ack_id.strip()]
        if from_utc is not None:
            items = [d for d in items if d.created_at_utc >= from_utc]
        if to_utc is not None:
            items = [d for d in items if d.created_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return self.deliveries.get(delivery_id)

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        self.audit_entries.insert(0, entry)
        return Result.ok(entry)

    async def list_audit_log(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[OperatorAuditEntry]:
        items = list(self.audit_entries)
        if actor_subject:
            items = [e for e in items if e.actor_subject == actor_subject.strip()]
        if action:
            items = [e for e in items if e.action == action.strip()]
        if resource_type:
            items = [e for e in items if e.resource_type == resource_type.strip()]
        if resource_id:
            items = [e for e in items if e.resource_id == resource_id.strip()]
        if from_utc is not None:
            items = [e for e in items if e.created_at_utc >= from_utc]
        if to_utc is not None:
            items = [e for e in items if e.created_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_platform_workflow_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        _ = workflow_type
        clean_wf = workflow_id.strip()
        if not clean_wf:
            return WorkflowPipelineContext()
        corr_id = extract_workflow_correlation_id(clean_wf)
        raw_event = next(
            (r for r in self.raw_events.values() if r.correlation_id in (corr_id, clean_wf)),
            None,
        )
        deliveries = tuple(
            d
            for d in self.deliveries.values()
            if d.correlation_id in (corr_id, clean_wf) or d.source_ref_id in (corr_id, clean_wf)
        )
        return WorkflowPipelineContext(
            correlation_id=corr_id,
            raw_event=raw_event,
            deliveries=deliveries,
            batch_records=(),
        )


class FakeReplayCoordinator:
    """In-memory ReplayCoordinatorPort implementation with idempotency tracking."""

    def __init__(self) -> None:
        self.executed: list[ExecuteReplayCommandDTO] = []
        self._by_key: dict[str, ReplayExecutionResultDTO] = {}

    def register_processor(self, processor: StageReplayProcessorPort) -> None:
        _ = processor

    async def preview(
        self, request: ReplayPreviewRequestDTO
    ) -> Result[ReplayPreviewResponseDTO, DomainError]:
        now = datetime.now(UTC)
        return Result.ok(
            ReplayPreviewResponseDTO(
                target_id=request.target_id,
                target_type=request.target_type,
                target_stage=request.target_stage,
                affected_entity_count=1,
                total_record_count=98,
                window_start_utc=now - timedelta(hours=1),
                window_end_utc=now,
                estimated_duration_seconds=2.5,
                will_deliver_to_egress=True,
                requires_idempotency_key=True,
            )
        )

    async def execute(
        self, command: ExecuteReplayCommandDTO
    ) -> Result[ReplayExecutionResultDTO, DomainError]:
        existing = self._by_key.get(command.idempotency_key)
        if existing is not None:
            return Result.ok(
                ReplayExecutionResultDTO(
                    replay_id=existing.replay_id,
                    target_id=existing.target_id,
                    target_type=existing.target_type,
                    trace_id=existing.trace_id,
                    target_stage=existing.target_stage,
                    status=existing.status,
                    initiated_at_utc=existing.initiated_at_utc,
                    was_idempotency_hit=True,
                )
            )
        self.executed.append(command)
        out = ReplayExecutionResultDTO(
            replay_id=f"ig_rpl_{len(self.executed)}",
            target_id=command.target_id,
            target_type=command.target_type,
            trace_id=f"ig_trc_replay_{len(self.executed)}",
            target_stage=command.target_stage,
            status=ReplayStatus.COMPLETED,
            initiated_at_utc=datetime.now(UTC),
            was_idempotency_hit=False,
        )
        self._by_key[command.idempotency_key] = out
        return Result.ok(out)


class FakePipelineCatalog:
    """In-memory PipelineCatalogPort implementation."""

    def __init__(self, items: Sequence[PipelineWithLiveMetricsDto] = ()) -> None:
        self._items = tuple(items)

    async def list_pipelines(self) -> tuple[PipelineWithLiveMetricsDto, ...]:
        return self._items


def build_test_runtime(
    *,
    harness: OidcTestHarness,
    platform_ops_store: PlatformOpsStorePort,
    storage: FakeObjectStorage | None = None,
    replay_coordinator: FakeReplayCoordinator | None = None,
    pipeline_catalog: FakePipelineCatalog | None = None,
    trusted_proxy_cidrs: tuple[str, ...] = (),
    cell_org_unit_id: str | None = None,
    plugin_bundle: ApiPluginBundle | None = None,
    plugin_extensions: ApiPluginRuntimeExtensions | None = None,
) -> ApiRuntime:
    return ApiRuntime(
        authz_runtime=harness.authz_runtime,
        platform_ops_store=platform_ops_store,
        object_storage=storage,
        replay_coordinator=replay_coordinator,
        pipeline_catalog=pipeline_catalog,
        trusted_proxy_cidrs=trusted_proxy_cidrs,
        cell_org_unit_id=cell_org_unit_id,
        plugin_bundle=plugin_bundle,
        plugin_extensions=plugin_extensions or ApiPluginRuntimeExtensions(),
    )


__all__ = [
    "FakeObjectStorage",
    "FakePipelineCatalog",
    "FakeReplayCoordinator",
    "InMemoryPlatformOpsStore",
    "OidcTestHarness",
    "_PublicDnsResolver",
    "build_test_runtime",
]
