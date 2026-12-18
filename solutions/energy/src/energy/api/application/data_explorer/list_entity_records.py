"""Co-located CQRS use cases for listing Data Explorer and connection-scoped entity records."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from audit import PlatformAuditAction
from connections import ConnectionRepositoryPort
from energy.api.application.data_explorer.dtos import CanonicalEntitySpec, DataRecordRowDto
from energy.api.application.data_explorer.handlers import (
    default_entity_handler_registry,
    resolve_connection_entity_target,
)
from energy.api.application.data_explorer.registry import (
    EntityHandlerRegistry,
    EntityListContext,
)
from energy.api.ports import (
    DataExplorerEntityKey,
    EnergyOpsStorePort,
)
from energy.entities.models import (
    MeterEventCategory,
    MeterEventSeverity,
)
from energy.logic.vee.ports import SilverReadingsQueryPort
from http_api import (
    AuthenticatedOperator,
    PiiVisibilityMode,
    PlatformOpsStorePort,
    append_operator_audit,
    require_aware_now,
    utc_now,
)
from seedwork import AuthorizationError, DomainError, Result, TransientError, ValidationError


@dataclass(frozen=True)
class ListDataEntityRecordsQuery:
    """Co-located query DTO for listing schema-driven canonical records."""

    entity_key: DataExplorerEntityKey | str
    query: str | None = None
    connection_id: str | None = None
    event_category: MeterEventCategory | None = None
    severity: MeterEventSeverity | None = None
    status: str | None = None
    hes_vendor: str | None = None
    batch_id: str | None = None
    obis_code: str | None = None
    limit: int = 50
    offset: int = 0
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED


@dataclass(frozen=True)
class ListDataEntityRecordsResultDto:
    """Schema-driven Data Explorer tabular page response."""

    spec: CanonicalEntitySpec
    total_count: int
    limit: int
    offset: int
    pii_masked: bool
    rows: tuple[DataRecordRowDto, ...]


class ListDataEntityRecordsUseCase:
    """List paginated schema-driven rows via EntityHandlerRegistry with centralized PII audit."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        audit_store: PlatformOpsStorePort | None = None,
        silver_query: SilverReadingsQueryPort | None = None,
        connection_repo: ConnectionRepositoryPort | None = None,
        registry: EntityHandlerRegistry | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._ops_store = ops_store
        self._audit_store = audit_store
        self._silver_query = silver_query
        self._connections = connection_repo
        self._registry = registry if registry is not None else default_entity_handler_registry()
        self._clock = clock

    async def _audit_unmasked_list_if_required(
        self,
        *,
        spec: CanonicalEntitySpec,
        query: ListDataEntityRecordsQuery,
        operator: AuthenticatedOperator,
        safe_limit: int,
        safe_offset: int,
        row_count: int,
        now: datetime,
    ) -> DomainError | None:
        meta: dict[str, str] = {
            "entity_key": spec.entity_key.value,
            "access_mode": "list",
            "limit": str(safe_limit),
            "offset": str(safe_offset),
            "row_count": str(row_count),
        }
        if query.connection_id and query.connection_id.strip():
            meta["connection_id"] = query.connection_id.strip()
        audit_res = await append_operator_audit(
            self._audit_store,
            operator=operator,
            action=PlatformAuditAction.PII_RECORD_VIEW,
            resource_type=f"data:{spec.entity_key.value}",
            resource_id="*list",
            reason=(
                f"Operator viewed unmasked {spec.entity_key.value} list page ({row_count} rows)."
            ),
            metadata=meta,
            now=now,
            failure_event="data_explorer_pii_audit_append_failed",
            unavailable_message="Audit log store is unavailable; refusing unaudited PII list access.",
        )
        return audit_res.unwrap_err() if audit_res.is_err else None

    async def execute(
        self,
        query: ListDataEntityRecordsQuery,
        *,
        operator: AuthenticatedOperator | None = None,
    ) -> Result[ListDataEntityRecordsResultDto, DomainError]:
        handler = self._registry.get(query.entity_key)
        if handler is None:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_ENTITY",
                    message=f"Unknown canonical entity key '{query.entity_key}'.",
                    remediation_hint="Use /api/v1/data/entities to discover valid entity keys.",
                )
            )
        spec = handler.spec
        requires_pii_audit = (
            spec.pii_protected and query.visibility_mode is PiiVisibilityMode.UNMASKED
        )
        audit_now: datetime | None = None
        if requires_pii_audit:
            if operator is None:
                return Result.fail(
                    AuthorizationError(
                        code="PII_AUDIT_OPERATOR_REQUIRED",
                        message="Authenticated operator context is required for unmasked PII access.",
                        remediation_hint="Pass AuthenticatedOperator when requesting UNMASKED PII.",
                    )
                )
            if self._audit_store is None:
                return Result.fail(
                    TransientError(
                        code="AUDIT_STORE_UNAVAILABLE",
                        message="Audit log store is unavailable; refusing unaudited PII list access.",
                        remediation_hint=(
                            "Wire PlatformOpsStorePort on app.state.api_host before executing "
                            "audited actions."
                        ),
                    )
                )
            now_res = require_aware_now(self._clock)
            if now_res.is_err:
                return Result.fail(now_res.unwrap_err())
            audit_now = now_res.unwrap()
        safe_limit = max(1, min(query.limit, 200))
        safe_offset = max(0, query.offset)
        pii_masked = spec.pii_protected and query.visibility_mode is not PiiVisibilityMode.UNMASKED

        page_res = await handler.list_records(
            EntityListContext(
                ops_store=self._ops_store,
                silver_query=self._silver_query,
                connection_repo=self._connections,
                query=query.query,
                connection_id=query.connection_id,
                event_category=query.event_category,
                severity=query.severity,
                status=query.status,
                hes_vendor=query.hes_vendor,
                batch_id=query.batch_id,
                obis_code=query.obis_code,
                visibility_mode=query.visibility_mode,
                safe_limit=safe_limit,
                safe_offset=safe_offset,
            )
        )
        if page_res.is_err:
            return Result.fail(page_res.unwrap_err())
        page = page_res.unwrap()

        if requires_pii_audit and operator is not None and audit_now is not None:
            audit_err = await self._audit_unmasked_list_if_required(
                spec=spec,
                query=query,
                operator=operator,
                safe_limit=safe_limit,
                safe_offset=safe_offset,
                row_count=len(page.rows),
                now=audit_now,
            )
            if audit_err is not None:
                return Result.fail(audit_err)

        return Result.ok(
            ListDataEntityRecordsResultDto(
                spec=spec,
                total_count=page.total_count,
                limit=safe_limit,
                offset=safe_offset,
                pii_masked=pii_masked,
                rows=page.rows,
            )
        )


@dataclass(frozen=True)
class ListConnectionEntityRecordsQuery:
    """Co-located query DTO for schema-driven records scoped to a subscribed connection entity."""

    connection_id: str
    entity_id: str
    query: str | None = None
    status: str | None = None
    hes_vendor: str | None = None
    batch_id: str | None = None
    obis_code: str | None = None
    limit: int = 50
    offset: int = 0
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED


class ListConnectionEntityRecordsUseCase:
    """List canonical records scoped to a single subscribed connection entity via SSOT query."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        audit_store: PlatformOpsStorePort | None = None,
        silver_query: SilverReadingsQueryPort | None = None,
        connection_repo: ConnectionRepositoryPort | None = None,
        registry: EntityHandlerRegistry | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._ops_store = ops_store
        self._audit_store = audit_store
        self._silver_query = silver_query
        self._connections = connection_repo
        self._registry = registry if registry is not None else default_entity_handler_registry()
        self._clock = clock

    async def execute(
        self,
        query: ListConnectionEntityRecordsQuery,
        *,
        operator: AuthenticatedOperator | None = None,
        resolved_target: tuple[str, CanonicalEntitySpec] | None = None,
    ) -> Result[ListDataEntityRecordsResultDto, DomainError]:
        if resolved_target is not None:
            conn_id, spec = resolved_target
        else:
            target_res = await resolve_connection_entity_target(
                connection_repo=self._connections,
                connection_id=query.connection_id,
                entity_id=query.entity_id,
                registry=self._registry,
            )
            if target_res.is_err:
                return Result.fail(target_res.unwrap_err())
            conn_id, spec = target_res.unwrap()
        return await ListDataEntityRecordsUseCase(
            ops_store=self._ops_store,
            audit_store=self._audit_store,
            silver_query=self._silver_query,
            connection_repo=self._connections,
            registry=self._registry,
            clock=self._clock,
        ).execute(
            ListDataEntityRecordsQuery(
                entity_key=spec.entity_key,
                query=query.query,
                connection_id=conn_id,
                status=query.status,
                hes_vendor=query.hes_vendor,
                batch_id=query.batch_id,
                obis_code=query.obis_code,
                limit=query.limit,
                offset=query.offset,
                visibility_mode=query.visibility_mode,
            ),
            operator=operator,
        )
