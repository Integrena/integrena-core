"""Concrete PostgreSQL Data Explorer handlers, default registry, and target resolution."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from connections import ConnectionRepositoryPort
from energy_api_plugin.application.data_explorer.dtos import CanonicalEntitySpec, DataRecordRowDto
from energy_api_plugin.application.data_explorer.interval_handler import (
    IntervalReadingEntityHandler,
)
from energy_api_plugin.application.data_explorer.registry import (
    DataExplorerEntityHandler,
    EntityHandlerRegistry,
    EntityListContext,
    EntityListPage,
)
from energy_api_plugin.application.data_explorer.serializers import (
    serialize_consumer,
    serialize_device_command,
    serialize_grid_topology,
    serialize_hes_binding,
    serialize_meter_asset,
    serialize_meter_event,
    serialize_premise,
    serialize_service_order,
    serialize_service_point,
    serialize_work_order,
)
from energy_api_plugin.application.data_explorer.specs import (
    CONSUMERS_SPEC,
    DEVICE_COMMANDS_SPEC,
    GRID_TOPOLOGY_SPEC,
    METER_ASSETS_SPEC,
    METER_EVENTS_SPEC,
    METER_HES_BINDINGS_SPEC,
    PREMISES_SPEC,
    SERVICE_ORDERS_SPEC,
    SERVICE_POINTS_SPEC,
    WORK_ORDERS_SPEC,
)
from energy_api_plugin.ports import DataExplorerEntityKey, RecordDetailSnapshot
from energy_canonical import (
    CanonicalSyncEntityType,
    Consumer,
    DeviceCommand,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterHesBinding,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from http_api import OpsPage, PiiVisibilityMode
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError


class _PostgresEntityHandler[TRecord]:
    """Reusable strongly-typed Data Explorer handler for PostgreSQL canonical entities."""

    def __init__(
        self,
        *,
        spec: CanonicalEntitySpec,
        fetch_page: Callable[[EntityListContext], Awaitable[OpsPage[TRecord]]],
        serialize_row: Callable[[TRecord, PiiVisibilityMode], DataRecordRowDto],
        extract_detail: Callable[[RecordDetailSnapshot], TRecord | None],
        extract_source_connection_id: Callable[[TRecord], str | None],
    ) -> None:
        self._spec = spec
        self._fetch_page = fetch_page
        self._serialize_row = serialize_row
        self._extract_detail = extract_detail
        self._extract_source_connection_id = extract_source_connection_id

    @property
    def spec(self) -> CanonicalEntitySpec:
        return self._spec

    @property
    def supports_detail(self) -> bool:
        return True

    async def list_records(self, ctx: EntityListContext) -> Result[EntityListPage, DomainError]:
        page = await self._fetch_page(ctx)
        rows = tuple(self._serialize_row(item, ctx.visibility_mode) for item in page.items)
        return Result.ok(EntityListPage(total_count=page.total_count, rows=rows))

    def serialize_detail(
        self,
        snapshot: RecordDetailSnapshot,
        *,
        visibility_mode: PiiVisibilityMode,
    ) -> DataRecordRowDto:
        record = self._extract_detail(snapshot)
        if record is None:
            return DataRecordRowDto(fields=())
        return self._serialize_row(record, visibility_mode)

    def extract_source_connection_id(self, snapshot: RecordDetailSnapshot) -> str | None:
        record = self._extract_detail(snapshot)
        if record is None:
            return None
        return self._extract_source_connection_id(record)


def _no_connection_id(_item: object) -> str | None:
    return None


def _build_default_handlers() -> tuple[DataExplorerEntityHandler, ...]:
    return (
        _PostgresEntityHandler[Consumer](
            spec=CONSUMERS_SPEC,
            fetch_page=lambda ctx: ctx.ops_store.list_consumers(
                query=ctx.query,
                status=ctx.status,
                source_connection_id=ctx.connection_id,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
            serialize_row=serialize_consumer,
            extract_detail=lambda snap: snap.consumer,
            extract_source_connection_id=lambda item: item.source_connection_id,
        ),
        _PostgresEntityHandler[Premise](
            spec=PREMISES_SPEC,
            fetch_page=lambda ctx: ctx.ops_store.list_premises(
                query=ctx.query,
                source_connection_id=ctx.connection_id,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
            serialize_row=serialize_premise,
            extract_detail=lambda snap: snap.premise,
            extract_source_connection_id=lambda item: item.source_connection_id,
        ),
        _PostgresEntityHandler[ServicePoint](
            spec=SERVICE_POINTS_SPEC,
            fetch_page=lambda ctx: ctx.ops_store.list_service_points(
                query=ctx.query,
                status=ctx.status,
                source_connection_id=ctx.connection_id,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
            serialize_row=serialize_service_point,
            extract_detail=lambda snap: snap.service_point,
            extract_source_connection_id=lambda item: item.source_connection_id,
        ),
        _PostgresEntityHandler[MeterAsset](
            spec=METER_ASSETS_SPEC,
            fetch_page=lambda ctx: ctx.ops_store.list_meter_assets(
                query=ctx.query,
                status=ctx.status,
                source_connection_id=ctx.connection_id,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
            serialize_row=serialize_meter_asset,
            extract_detail=lambda snap: snap.meter_asset,
            extract_source_connection_id=lambda item: item.source_connection_id,
        ),
        _PostgresEntityHandler[MeterHesBinding](
            spec=METER_HES_BINDINGS_SPEC,
            fetch_page=lambda ctx: ctx.ops_store.list_meter_hes_bindings(
                query=ctx.query,
                hes_vendor=ctx.hes_vendor or ctx.status,
                source_connection_id=ctx.connection_id,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
            serialize_row=serialize_hes_binding,
            extract_detail=lambda snap: snap.hes_binding,
            extract_source_connection_id=lambda item: item.source_connection_id,
        ),
        _PostgresEntityHandler[GridTopology](
            spec=GRID_TOPOLOGY_SPEC,
            fetch_page=lambda ctx: ctx.ops_store.list_grid_topology(
                query=ctx.query,
                source_connection_id=ctx.connection_id,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
            serialize_row=serialize_grid_topology,
            extract_detail=lambda snap: snap.grid_topology,
            extract_source_connection_id=lambda item: item.source_connection_id,
        ),
        _PostgresEntityHandler[ServiceOrder](
            spec=SERVICE_ORDERS_SPEC,
            fetch_page=lambda ctx: ctx.ops_store.list_service_orders(
                query=ctx.query,
                status=ctx.status,
                source_connection_id=ctx.connection_id,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
            serialize_row=serialize_service_order,
            extract_detail=lambda snap: snap.service_order,
            extract_source_connection_id=lambda item: item.source_connection_id,
        ),
        _PostgresEntityHandler[WorkOrder](
            spec=WORK_ORDERS_SPEC,
            fetch_page=lambda ctx: ctx.ops_store.list_work_orders(
                query=ctx.query,
                status=ctx.status,
                source_connection_id=ctx.connection_id,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
            serialize_row=serialize_work_order,
            extract_detail=lambda snap: snap.work_order,
            extract_source_connection_id=lambda item: item.source_connection_id,
        ),
        _PostgresEntityHandler[MeterEvent](
            spec=METER_EVENTS_SPEC,
            fetch_page=lambda ctx: ctx.ops_store.list_meter_events(
                query=ctx.query,
                event_category=ctx.event_category,
                severity=ctx.severity,
                status=ctx.status,
                hes_vendor=ctx.hes_vendor,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
            serialize_row=serialize_meter_event,
            extract_detail=lambda snap: snap.meter_event,
            extract_source_connection_id=_no_connection_id,
        ),
        _PostgresEntityHandler[DeviceCommand](
            spec=DEVICE_COMMANDS_SPEC,
            fetch_page=lambda ctx: ctx.ops_store.list_device_commands(
                query=ctx.query,
                status=ctx.status,
                hes_vendor=ctx.hes_vendor,
                batch_id=ctx.batch_id,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
            serialize_row=serialize_device_command,
            extract_detail=lambda snap: snap.device_command,
            extract_source_connection_id=_no_connection_id,
        ),
        IntervalReadingEntityHandler(),
    )


_DEFAULT_ENTITY_HANDLER_REGISTRY = EntityHandlerRegistry(_build_default_handlers())


def default_entity_handler_registry() -> EntityHandlerRegistry:
    """Return the immutable default Data Explorer EntityHandlerRegistry."""
    return _DEFAULT_ENTITY_HANDLER_REGISTRY


def resolve_entity_spec(entity_key: DataExplorerEntityKey | str) -> CanonicalEntitySpec | None:
    """Resolve canonical entity catalog spec by plural key."""
    return _DEFAULT_ENTITY_HANDLER_REGISTRY.resolve_spec(entity_key)


def resolve_entity_spec_for_canonical_type(
    canonical_type: CanonicalSyncEntityType | str,
) -> CanonicalEntitySpec | None:
    """Resolve canonical entity catalog spec by singular CanonicalSyncEntityType."""
    return _DEFAULT_ENTITY_HANDLER_REGISTRY.resolve_spec_for_canonical_type(canonical_type)


async def resolve_connection_entity_target(
    *,
    connection_repo: ConnectionRepositoryPort | None,
    connection_id: str,
    entity_id: str,
    registry: EntityHandlerRegistry | None = None,
) -> Result[tuple[str, CanonicalEntitySpec], DomainError]:
    """Validate (connection_id, entity_id) ownership and map it to its CanonicalEntitySpec."""
    if connection_repo is None:
        return Result.fail(
            TransientError(
                code="CONNECTIONS_STORE_UNAVAILABLE",
                message="Connections persistence store is not configured on this API runtime.",
                remediation_hint="Wire ConnectionRepositoryPort before serving requests.",
            )
        )
    conn = await connection_repo.get_by_id(connection_id)
    if conn is None:
        return Result.fail(
            NotFoundError(
                code="CONNECTION_NOT_FOUND",
                message=f"Connection '{connection_id}' was not found.",
                remediation_hint="Verify connection_id.",
            )
        )
    entity = await connection_repo.get_entity_by_id(entity_id)
    if entity is None or entity.connection_id != conn.id:
        return Result.fail(
            NotFoundError(
                code="CONNECTION_ENTITY_NOT_FOUND",
                message=f"Entity '{entity_id}' was not found on connection '{connection_id}'.",
                remediation_hint="Verify connection_id and entity_id.",
            )
        )
    effective_registry = registry if registry is not None else _DEFAULT_ENTITY_HANDLER_REGISTRY
    spec = effective_registry.resolve_spec_for_canonical_type(entity.canonical_entity_type)
    if spec is None:
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_ENTITY",
                message=(
                    f"Canonical entity type '{entity.canonical_entity_type}' is not "
                    "supported for record inspection."
                ),
                remediation_hint="Use /api/v1/data/entities to inspect supported canonical types.",
            )
        )
    return Result.ok((conn.id, spec))
