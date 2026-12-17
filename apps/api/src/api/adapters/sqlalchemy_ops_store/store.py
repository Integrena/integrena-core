"""Composition root for the PostgreSQL OpsStorePort adapter."""

from __future__ import annotations

from api.adapters.sqlalchemy_ops_store._explorer_lists import _ExplorerListsMixin
from api.adapters.sqlalchemy_ops_store._lineage import (
    search_lineage_snapshot as _search_lineage_snapshot,
)
from api.adapters.sqlalchemy_ops_store._ops_queries import _OperationalQueriesMixin
from api.adapters.sqlalchemy_ops_store._record_detail import (
    get_record_detail_snapshot as _get_record_detail_snapshot,
)
from api.adapters.sqlalchemy_ops_store._record_detail import (
    resolve_record_detail_loader as _resolve_record_detail_loader,
)
from api.adapters.sqlalchemy_ops_store._workflow_context import (
    get_workflow_pipeline_context as _get_workflow_pipeline_context,
)
from api.ports import (
    LineageDbSnapshot,
    OpsStorePort,
    RecordDetailSnapshot,
    WorkflowPipelineContext,
)


class SqlAlchemyOpsStore(_OperationalQueriesMixin, _ExplorerListsMixin, OpsStorePort):
    """Production PostgreSQL operational store using REPEATABLE READ READ ONLY snapshot reads."""

    async def search_lineage_snapshot(self, query: str) -> LineageDbSnapshot:
        """Execute all <2s lineage lookups & correlation cross-links inside ONE DB session."""
        if not query.strip():
            return LineageDbSnapshot()
        async with self._read_only_snapshot_session() as session:
            return await _search_lineage_snapshot(session, query)

    async def get_record_detail_snapshot(
        self, *, entity_type: str, record_id: str
    ) -> RecordDetailSnapshot | None:
        """Resolve a canonical record detail snapshot via the Open-Closed loader registry."""
        clean_id = record_id.strip()
        if not clean_id:
            return None
        resolved = _resolve_record_detail_loader(entity_type)
        if resolved is None:
            return None
        async with self._read_only_snapshot_session() as session:
            return await _get_record_detail_snapshot(
                session,
                entity_type=entity_type,
                record_id=clean_id,
                resolved=resolved,
            )

    async def get_workflow_pipeline_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        """Resolve batch inbound audit, outbound deliveries, and record list for one workflow run."""
        if not workflow_id.strip():
            return WorkflowPipelineContext()
        async with self._read_only_snapshot_session() as session:
            return await _get_workflow_pipeline_context(
                session, workflow_id=workflow_id, workflow_type=workflow_type
            )
