"""Co-located CQRS read use cases for Pipelines, Connections Health, Meter Events, and Audit Log."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from api.ports import (
    ConnectionHealthDto,
    ConnectionHealthPort,
    OpsPage,
    OpsStorePort,
    PipelineCatalogPort,
    PipelineWithLiveMetricsDto,
)
from audit import OperatorAuditEntry
from energy_canonical import (
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from seedwork import DomainError, Result, TransientError, ValidationError, require_aware_utc


@dataclass(frozen=True)
class ListMeterEventsQuery:
    """Co-located CQRS query DTO for paginated canonical Meter Events listing."""

    query: str | None = None
    event_category: MeterEventCategory | None = None
    severity: MeterEventSeverity | None = None
    status: MeterEventStatus | None = None
    hes_vendor: str | None = None
    feeder_id: str | None = None
    transformer_id: str | None = None
    meter_serial: str | None = None
    from_utc: datetime | None = None
    to_utc: datetime | None = None
    limit: int = 100
    offset: int = 0


@dataclass(frozen=True)
class ListAuditLogQuery:
    """Co-located CQRS query DTO for paginated immutable Operator Audit Log listing."""

    actor_subject: str | None = None
    action: str | None = None
    resource_type: str | None = None
    resource_id: str | None = None
    from_utc: datetime | None = None
    to_utc: datetime | None = None
    limit: int = 100
    offset: int = 0


class ListPipelinesUseCase:
    """Lists declarative PipelineGraphSpec definitions merged with live 24h stage counts."""

    def __init__(self, *, pipeline_catalog: PipelineCatalogPort | None) -> None:
        self._pipeline_catalog = pipeline_catalog

    async def execute(self) -> Result[tuple[PipelineWithLiveMetricsDto, ...], DomainError]:
        if self._pipeline_catalog is None:
            return Result.fail(
                TransientError(
                    code="PIPELINE_CATALOG_UNAVAILABLE",
                    message="Pipeline catalog adapter is not configured on ApiRuntime.",
                    remediation_hint="Attach PipelineCatalogPort to ApiRuntime at startup.",
                )
            )
        return Result.ok(await self._pipeline_catalog.list_pipelines())


class GetConnectionsHealthUseCase:
    """Inspects live HES/MDM/SAP/OMS endpoint reachability, circuit states, and mTLS certs."""

    def __init__(self, *, connection_health: ConnectionHealthPort | None) -> None:
        self._connection_health = connection_health

    async def execute(self) -> Result[tuple[ConnectionHealthDto, ...], DomainError]:
        if self._connection_health is None:
            return Result.fail(
                TransientError(
                    code="CONNECTION_HEALTH_UNAVAILABLE",
                    message="Connection health adapter is not configured on ApiRuntime.",
                    remediation_hint="Attach RepositoryConnectionHealthAdapter to ApiRuntime.",
                )
            )
        return Result.ok(await self._connection_health.list_connection_health())


class ListMeterEventsUseCase:
    """Lists paginated canonical Meter Events through OpsStorePort."""

    def __init__(self, *, ops_store: OpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(
        self, query: ListMeterEventsQuery
    ) -> Result[OpsPage[MeterEvent], DomainError]:
        if query.from_utc is not None:
            from_err = require_aware_utc(query.from_utc, field_name="from_utc")
            if from_err is not None:
                return Result.fail(from_err)
        if query.to_utc is not None:
            to_err = require_aware_utc(query.to_utc, field_name="to_utc")
            if to_err is not None:
                return Result.fail(to_err)
        if (
            query.from_utc is not None
            and query.to_utc is not None
            and query.from_utc > query.to_utc
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_TIME_RANGE",
                    message="from_utc must be less than or equal to to_utc.",
                    remediation_hint="Provide a valid UTC date range where from_utc <= to_utc.",
                )
            )
        page = await self._ops_store.list_meter_events(
            query=query.query,
            event_category=query.event_category,
            severity=query.severity,
            status=query.status,
            hes_vendor=query.hes_vendor,
            feeder_id=query.feeder_id,
            transformer_id=query.transformer_id,
            meter_serial=query.meter_serial,
            from_utc=query.from_utc,
            to_utc=query.to_utc,
            limit=query.limit,
            offset=query.offset,
        )
        return Result.ok(page)


class ListAuditLogUseCase:
    """Lists paginated immutable Operator Audit Log entries through OpsStorePort."""

    def __init__(self, *, ops_store: OpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(self, query: ListAuditLogQuery) -> OpsPage[OperatorAuditEntry]:
        return await self._ops_store.list_audit_log(
            actor_subject=query.actor_subject,
            action=query.action,
            resource_type=query.resource_type,
            resource_id=query.resource_id,
            from_utc=query.from_utc,
            to_utc=query.to_utc,
            limit=query.limit,
            offset=query.offset,
        )
