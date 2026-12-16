"""Co-located CQRS read use cases for Pipelines, Connections Health, Outages, and Audit Log."""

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
    OutageRecord,
    OutageStatus,
)
from seedwork import DomainError, Result, TransientError


@dataclass(frozen=True)
class ListOutagesQuery:
    """Co-located CQRS query DTO for paginated Grid Outages listing."""

    status: OutageStatus | None = None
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


class ListOutagesUseCase:
    """Lists paginated Grid Outages through OpsStorePort."""

    def __init__(self, *, ops_store: OpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(self, query: ListOutagesQuery) -> OpsPage[OutageRecord]:
        return await self._ops_store.list_outages(
            status=query.status,
            feeder_id=query.feeder_id,
            transformer_id=query.transformer_id,
            meter_serial=query.meter_serial,
            from_utc=query.from_utc,
            to_utc=query.to_utc,
            limit=query.limit,
            offset=query.offset,
        )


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
