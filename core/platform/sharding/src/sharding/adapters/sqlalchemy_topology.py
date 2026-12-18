"""Explicit SQLAlchemy Data Mapper adapter for Control Plane shard topology."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort, run_db_read
from sharding.adapters.models import (
    ControlDatabaseShardRecord,
    ControlTenantRecord,
    ControlTenantShardBindingRecord,
    ControlVirtualBucketAssignmentRecord,
)
from sharding.domain.constants import (
    DatabaseShardStatus,
    ShardRoutingStrategy,
    TenantDirectoryStatus,
)
from sharding.domain.topology import (
    ShardEndpointDTO,
    TenantDirectoryEntryDTO,
    VirtualBucketAssignmentDTO,
)
from sharding.ports.shard_topology_port import ShardTopologyRepositoryPort


def _shard_to_dto(record: ControlDatabaseShardRecord) -> ShardEndpointDTO:
    return ShardEndpointDTO(
        shard_id=record.id,
        shard_name=record.name,
        writer_dsn=record.writer_dsn,
        reader_dsn=record.reader_dsn,
        status=DatabaseShardStatus(record.status),
        routing_strategy=ShardRoutingStrategy(record.routing_strategy),
    )


def _effective_endpoint(
    record: ControlDatabaseShardRecord,
    *,
    binding_status: DatabaseShardStatus | None,
    tenant_status: TenantDirectoryStatus,
) -> ShardEndpointDTO | None:
    shard_status = DatabaseShardStatus(record.status)
    if (
        shard_status is DatabaseShardStatus.INACTIVE
        or binding_status is DatabaseShardStatus.INACTIVE
        or tenant_status is TenantDirectoryStatus.SUSPENDED
    ):
        return None
    effective_status = shard_status
    if (
        shard_status is DatabaseShardStatus.WRITE_FENCED
        or binding_status is DatabaseShardStatus.WRITE_FENCED
        or tenant_status is TenantDirectoryStatus.EXPORTING
    ):
        effective_status = DatabaseShardStatus.WRITE_FENCED
    return ShardEndpointDTO(
        shard_id=record.id,
        shard_name=record.name,
        writer_dsn=record.writer_dsn,
        reader_dsn=record.reader_dsn,
        status=effective_status,
        routing_strategy=ShardRoutingStrategy(record.routing_strategy),
    )


def _tenant_to_dto(record: ControlTenantRecord) -> TenantDirectoryEntryDTO:
    return TenantDirectoryEntryDTO(
        tenant_id=record.tenant_id,
        app_slug=record.app_slug,
        root_org_unit_id=record.root_org_unit_id,
        shard_id=record.shard_id,
        status=TenantDirectoryStatus(record.status),
    )


def _bucket_to_dto(record: ControlVirtualBucketAssignmentRecord) -> VirtualBucketAssignmentDTO:
    return VirtualBucketAssignmentDTO(
        assignment_id=record.id,
        app_slug=record.app_slug,
        bucket_start=record.bucket_start,
        bucket_end=record.bucket_end,
        shard_id=record.shard_id,
    )


class SqlAlchemyShardTopologyRepository(ShardTopologyRepositoryPort):
    """Control Plane PostgreSQL adapter serving active tenant directory and shard placement."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def list_active_tenants(
        self,
        app_slug: str,
        *,
        shard_id: str | None = None,
    ) -> tuple[TenantDirectoryEntryDTO, ...]:
        clean_app = app_slug.strip().lower()

        async def _op(session: AsyncSession) -> tuple[TenantDirectoryEntryDTO, ...]:
            stmt = select(ControlTenantRecord).where(
                ControlTenantRecord.app_slug == clean_app,
                ControlTenantRecord.status == TenantDirectoryStatus.ACTIVE.value,
            )
            if shard_id is not None and shard_id.strip():
                stmt = stmt.where(ControlTenantRecord.shard_id == shard_id.strip())
            stmt = stmt.order_by(ControlTenantRecord.tenant_id.asc())
            rows = (await session.execute(stmt)).scalars().all()
            return tuple(_tenant_to_dto(r) for r in rows)

        return await run_db_read(self._db, _op)

    async def list_active_shards(self) -> tuple[ShardEndpointDTO, ...]:
        async def _op(session: AsyncSession) -> tuple[ShardEndpointDTO, ...]:
            stmt = select(ControlDatabaseShardRecord).where(
                ControlDatabaseShardRecord.status.in_(
                    (
                        DatabaseShardStatus.ACTIVE.value,
                        DatabaseShardStatus.REPLICATING.value,
                    )
                )
            )
            rows = (await session.execute(stmt)).scalars().all()
            return tuple(_shard_to_dto(r) for r in rows)

        return await run_db_read(self._db, _op)

    async def get_tenant_shard_endpoint(
        self,
        tenant_id: str,
        app_slug: str,
    ) -> ShardEndpointDTO | None:
        clean_tid = tenant_id.strip()
        clean_app = app_slug.strip().lower()

        async def _op(session: AsyncSession) -> ShardEndpointDTO | None:
            tenant_row = (
                await session.execute(
                    select(ControlTenantRecord).where(
                        ControlTenantRecord.tenant_id == clean_tid,
                        ControlTenantRecord.app_slug == clean_app,
                    )
                )
            ).scalar_one_or_none()
            if (
                tenant_row is not None
                and tenant_row.status == TenantDirectoryStatus.SUSPENDED.value
            ):
                return None

            binding_stmt = (
                select(ControlTenantShardBindingRecord, ControlDatabaseShardRecord)
                .join(
                    ControlDatabaseShardRecord,
                    ControlDatabaseShardRecord.id == ControlTenantShardBindingRecord.shard_id,
                )
                .where(
                    ControlTenantShardBindingRecord.tenant_id == clean_tid,
                    ControlTenantShardBindingRecord.app_slug == clean_app,
                )
            )
            bound_pair = (await session.execute(binding_stmt)).one_or_none()
            if bound_pair is not None:
                binding_rec, shard_rec = bound_pair
                return _effective_endpoint(
                    shard_rec,
                    binding_status=DatabaseShardStatus(binding_rec.status),
                    tenant_status=(
                        TenantDirectoryStatus(tenant_row.status)
                        if tenant_row is not None
                        else TenantDirectoryStatus.ACTIVE
                    ),
                )

            if tenant_row is None:
                return None
            shard = (
                await session.execute(
                    select(ControlDatabaseShardRecord).where(
                        ControlDatabaseShardRecord.id == tenant_row.shard_id
                    )
                )
            ).scalar_one_or_none()
            if shard is None:
                return None
            return _effective_endpoint(
                shard,
                binding_status=None,
                tenant_status=TenantDirectoryStatus(tenant_row.status),
            )

        return await run_db_read(self._db, _op)

    async def list_virtual_bucket_assignments_for_app(
        self,
        app_slug: str,
    ) -> tuple[tuple[VirtualBucketAssignmentDTO, ShardEndpointDTO], ...]:
        clean_app = app_slug.strip().lower()

        async def _op(
            session: AsyncSession,
        ) -> tuple[tuple[VirtualBucketAssignmentDTO, ShardEndpointDTO], ...]:
            stmt = (
                select(ControlVirtualBucketAssignmentRecord, ControlDatabaseShardRecord)
                .join(
                    ControlDatabaseShardRecord,
                    ControlVirtualBucketAssignmentRecord.shard_id == ControlDatabaseShardRecord.id,
                )
                .where(ControlVirtualBucketAssignmentRecord.app_slug == clean_app)
                .order_by(ControlVirtualBucketAssignmentRecord.bucket_start.asc())
            )
            rows = (await session.execute(stmt)).all()
            return tuple((_bucket_to_dto(bucket), _shard_to_dto(shard)) for bucket, shard in rows)

        return await run_db_read(self._db, _op)
