"""Open/Closed EntityHandlerRegistry and DataExplorerEntityHandler Protocol."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol

from connections import ConnectionRepositoryPort
from energy.api.application.data_explorer.dtos import CanonicalEntitySpec, DataRecordRowDto
from energy.api.ports import (
    DataExplorerEntityKey,
    EnergyOpsStorePort,
    RecordDetailSnapshot,
)
from energy.entities.models import (
    CanonicalSyncEntityType,
    MeterEventCategory,
    MeterEventSeverity,
)
from energy.logic.vee.ports import SilverReadingsQueryPort
from http_api import PiiVisibilityMode
from seedwork import DomainError, Result


@dataclass(frozen=True)
class EntityListContext:
    """Handler-facing filter and port context for listing canonical records."""

    ops_store: EnergyOpsStorePort
    silver_query: SilverReadingsQueryPort | None
    connection_repo: ConnectionRepositoryPort | None
    query: str | None
    connection_id: str | None
    event_category: MeterEventCategory | None
    severity: MeterEventSeverity | None
    status: str | None
    hes_vendor: str | None
    batch_id: str | None
    obis_code: str | None
    visibility_mode: PiiVisibilityMode
    safe_limit: int
    safe_offset: int


@dataclass(frozen=True)
class EntityListPage:
    """Paginated handler result returned to ListDataEntityRecordsUseCase."""

    total_count: int
    rows: tuple[DataRecordRowDto, ...]


class DataExplorerEntityHandler(Protocol):
    """Open/Closed handler contract for one Data Explorer canonical entity."""

    @property
    def spec(self) -> CanonicalEntitySpec: ...

    @property
    def supports_detail(self) -> bool: ...

    async def list_records(self, ctx: EntityListContext) -> Result[EntityListPage, DomainError]: ...

    def serialize_detail(
        self,
        snapshot: RecordDetailSnapshot,
        *,
        visibility_mode: PiiVisibilityMode,
    ) -> DataRecordRowDto: ...

    def extract_source_connection_id(self, snapshot: RecordDetailSnapshot) -> str | None: ...


class EntityHandlerRegistry:
    """Immutable O(1) registry dispatching Data Explorer operations by entity key."""

    def __init__(self, handlers: Sequence[DataExplorerEntityHandler]) -> None:
        ordered = tuple(handlers)
        by_key: dict[DataExplorerEntityKey, DataExplorerEntityHandler] = {}
        by_canonical_type: dict[CanonicalSyncEntityType, DataExplorerEntityHandler] = {}
        for handler in ordered:
            spec = handler.spec
            if spec.entity_key in by_key:
                raise ValueError(
                    f"Duplicate DataExplorerEntityHandler registered for entity_key "
                    f"'{spec.entity_key.value}'."
                )
            by_key[spec.entity_key] = handler
            if spec.canonical_entity_type is not None:
                if spec.canonical_entity_type in by_canonical_type:
                    raise ValueError(
                        f"Duplicate DataExplorerEntityHandler registered for "
                        f"canonical_entity_type '{spec.canonical_entity_type.value}'."
                    )
                by_canonical_type[spec.canonical_entity_type] = handler
        self._handlers: tuple[DataExplorerEntityHandler, ...] = ordered
        self._by_key: Mapping[DataExplorerEntityKey, DataExplorerEntityHandler] = MappingProxyType(
            by_key
        )
        self._by_canonical_type: Mapping[CanonicalSyncEntityType, DataExplorerEntityHandler] = (
            MappingProxyType(by_canonical_type)
        )

    @property
    def handlers(self) -> tuple[DataExplorerEntityHandler, ...]:
        """Return all registered handlers in deterministic catalog order."""
        return self._handlers

    def get(self, entity_key: DataExplorerEntityKey | str) -> DataExplorerEntityHandler | None:
        """Resolve an entity handler by plural key (enum or case-insensitive string)."""
        if isinstance(entity_key, DataExplorerEntityKey):
            return self._by_key.get(entity_key)
        try:
            key_enum = DataExplorerEntityKey(entity_key.strip().lower())
        except ValueError:
            return None
        return self._by_key.get(key_enum)

    def get_by_canonical_type(
        self, canonical_type: CanonicalSyncEntityType | str
    ) -> DataExplorerEntityHandler | None:
        """Resolve a connection-scoped entity handler by singular CanonicalSyncEntityType."""
        if isinstance(canonical_type, CanonicalSyncEntityType):
            return self._by_canonical_type.get(canonical_type)
        try:
            type_enum = CanonicalSyncEntityType(canonical_type.strip().upper())
        except ValueError:
            return None
        return self._by_canonical_type.get(type_enum)

    def resolve_spec(self, entity_key: DataExplorerEntityKey | str) -> CanonicalEntitySpec | None:
        """Resolve canonical entity spec by plural key."""
        handler = self.get(entity_key)
        return handler.spec if handler is not None else None

    def resolve_spec_for_canonical_type(
        self, canonical_type: CanonicalSyncEntityType | str
    ) -> CanonicalEntitySpec | None:
        """Resolve canonical entity spec by singular CanonicalSyncEntityType."""
        handler = self.get_by_canonical_type(canonical_type)
        return handler.spec if handler is not None else None

    def serialize_detail(
        self,
        entity_key: DataExplorerEntityKey | str,
        snapshot: RecordDetailSnapshot,
        *,
        visibility_mode: PiiVisibilityMode,
    ) -> DataRecordRowDto:
        """Serialize the primary record in a detail snapshot via its registered handler."""
        handler = self.get(entity_key)
        if handler is None:
            return DataRecordRowDto(fields=())
        return handler.serialize_detail(snapshot, visibility_mode=visibility_mode)

    def extract_source_connection_id(
        self,
        entity_key: DataExplorerEntityKey | str,
        snapshot: RecordDetailSnapshot,
    ) -> str | None:
        """Extract originating source_connection_id for a detail snapshot."""
        handler = self.get(entity_key)
        if handler is None:
            return None
        return handler.extract_source_connection_id(snapshot)
