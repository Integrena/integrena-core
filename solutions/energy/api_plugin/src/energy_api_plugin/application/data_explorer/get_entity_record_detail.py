"""Co-located CQRS use cases for single-record Data Explorer inspection and lineage."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from audit import PlatformAuditAction
from connections import ConnectionRepositoryPort
from energy_api_plugin.application.data_explorer.dtos import (
    CanonicalEntitySpec,
    DataEntityRecordDetailDto,
    DataEntityRecordLineageDto,
)
from energy_api_plugin.application.data_explorer.handlers import (
    default_entity_handler_registry,
    resolve_connection_entity_target,
)
from energy_api_plugin.application.data_explorer.registry import EntityHandlerRegistry
from energy_api_plugin.ports import (
    DataExplorerEntityKey,
    EnergyOpsStorePort,
)
from http_api import (
    AuthenticatedOperator,
    DeliveryWorkflowIdResolverPort,
    PiiVisibilityMode,
    PlatformOpsStorePort,
    append_operator_audit,
    require_aware_now,
    utc_now,
)
from seedwork import (
    AuthorizationError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)


@dataclass(frozen=True)
class GetDataEntityRecordDetailQuery:
    """Co-located query DTO for loading one canonical record + 4-stage lineage."""

    entity_key: DataExplorerEntityKey | str
    record_id: str
    expected_connection_id: str | None = None
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED


class GetDataEntityRecordDetailUseCase:
    """Fetch a single canonical record, apply server-side PII masking, and audit unmasked views."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        audit_store: PlatformOpsStorePort | None = None,
        registry: EntityHandlerRegistry | None = None,
        delivery_workflow_id_resolver: DeliveryWorkflowIdResolverPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._ops_store = ops_store
        self._audit_store = audit_store
        self._registry = registry if registry is not None else default_entity_handler_registry()
        self._delivery_workflow_id_resolver = delivery_workflow_id_resolver
        self._clock = clock

    async def execute(
        self,
        query: GetDataEntityRecordDetailQuery,
        *,
        operator: AuthenticatedOperator | None = None,
    ) -> Result[DataEntityRecordDetailDto, DomainError]:
        handler = self._registry.get(query.entity_key)
        if handler is None or not handler.supports_detail:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_ENTITY",
                    message=f"Record detail inspection is not supported for '{query.entity_key}'.",
                    remediation_hint="Provide a PostgreSQL canonical entity key.",
                )
            )
        spec = handler.spec
        clean_id = query.record_id.strip()
        if not clean_id:
            return Result.fail(
                ValidationError(
                    code="VALIDATION_ERROR",
                    message="record_id must be non-empty.",
                    remediation_hint="Provide a canonical record ID or business key.",
                )
            )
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
                        message="Audit log store is unavailable; refusing unaudited PII detail access.",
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

        snapshot = await self._ops_store.get_record_detail_snapshot(
            entity_type=spec.entity_key.value,
            record_id=clean_id,
        )
        expected_conn = (
            query.expected_connection_id.strip()
            if query.expected_connection_id and query.expected_connection_id.strip()
            else None
        )
        if snapshot is None or (
            expected_conn is not None
            and handler.extract_source_connection_id(snapshot) != expected_conn
        ):
            return Result.fail(
                NotFoundError(
                    code="RECORD_NOT_FOUND",
                    message=f"{spec.label} record '{clean_id}' was not found.",
                    remediation_hint="Verify the entity_key and record_id.",
                )
            )

        pii_masked = spec.pii_protected and query.visibility_mode is not PiiVisibilityMode.UNMASKED
        data = handler.serialize_detail(snapshot, visibility_mode=query.visibility_mode)

        if requires_pii_audit and operator is not None and audit_now is not None:
            meta: dict[str, str] = {
                "entity_key": spec.entity_key.value,
                "access_mode": "detail",
            }
            if expected_conn is not None:
                meta["connection_id"] = expected_conn
            audit_res = await append_operator_audit(
                self._audit_store,
                operator=operator,
                action=PlatformAuditAction.PII_RECORD_VIEW,
                resource_type=f"data:{spec.entity_key.value}",
                resource_id=snapshot.record_id,
                reason=(
                    f"Operator viewed unmasked {spec.entity_key.value} record "
                    f"'{snapshot.record_id}'."
                ),
                metadata=meta,
                now=audit_now,
                failure_event="data_explorer_pii_audit_append_failed",
                unavailable_message=(
                    "Audit log store is unavailable; refusing unaudited PII detail access."
                ),
            )
            if audit_res.is_err:
                return Result.fail(audit_res.unwrap_err())

        resolved_workflow_id = snapshot.workflow_id
        if resolved_workflow_id is None and self._delivery_workflow_id_resolver is not None:
            first_corr_dlv = next(
                (d for d in snapshot.deliveries if d.correlation_id and d.correlation_id.strip()),
                None,
            )
            if first_corr_dlv is not None:
                resolved_workflow_id = self._delivery_workflow_id_resolver.derive_workflow_id(
                    first_corr_dlv
                )

        return Result.ok(
            DataEntityRecordDetailDto(
                spec=spec,
                record_id=snapshot.record_id,
                pii_masked=pii_masked,
                data=data,
                lineage=DataEntityRecordLineageDto(
                    consumer=snapshot.consumer,
                    premise=snapshot.premise,
                    service_point=snapshot.service_point,
                    meter_asset=snapshot.meter_asset,
                    hes_binding=snapshot.hes_binding,
                    grid_topology=snapshot.grid_topology,
                    meter_event=snapshot.meter_event,
                    device_command=snapshot.device_command,
                    raw_event=snapshot.raw_event,
                    batches=snapshot.batches,
                    deliveries=snapshot.deliveries,
                    gem_entries=snapshot.gem_entries,
                    traces=snapshot.traces,
                    workflow_id=resolved_workflow_id,
                ),
            )
        )


@dataclass(frozen=True)
class GetConnectionEntityRecordDetailQuery:
    """Co-located query DTO for inspecting one record scoped to a connection entity."""

    connection_id: str
    entity_id: str
    record_id: str
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED


class GetConnectionEntityRecordDetailUseCase:
    """Inspect a single record owned by a subscribed connection entity via SSOT detail query."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        audit_store: PlatformOpsStorePort | None = None,
        connection_repo: ConnectionRepositoryPort | None = None,
        registry: EntityHandlerRegistry | None = None,
        delivery_workflow_id_resolver: DeliveryWorkflowIdResolverPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._ops_store = ops_store
        self._audit_store = audit_store
        self._connections = connection_repo
        self._registry = registry if registry is not None else default_entity_handler_registry()
        self._delivery_workflow_id_resolver = delivery_workflow_id_resolver
        self._clock = clock

    async def execute(
        self,
        query: GetConnectionEntityRecordDetailQuery,
        *,
        operator: AuthenticatedOperator | None = None,
        resolved_target: tuple[str, CanonicalEntitySpec] | None = None,
    ) -> Result[DataEntityRecordDetailDto, DomainError]:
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
        return await GetDataEntityRecordDetailUseCase(
            ops_store=self._ops_store,
            audit_store=self._audit_store,
            registry=self._registry,
            delivery_workflow_id_resolver=self._delivery_workflow_id_resolver,
            clock=self._clock,
        ).execute(
            GetDataEntityRecordDetailQuery(
                entity_key=spec.entity_key,
                record_id=query.record_id,
                expected_connection_id=conn_id,
                visibility_mode=query.visibility_mode,
            ),
            operator=operator,
        )
