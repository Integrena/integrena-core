"""SQLAlchemy adapter bridging Control Plane ``ShardPlacementPort`` onto PR 5A ``sharding`` tables."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime

from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from control_plane.domain import (
    BucketRangeSpec,
    ShardPlacementStrategy,
    ShardRegistrationSpec,
    ShardState,
    TenantRoutingStatus,
)
from control_plane.ports import ShardPlacementPort
from database import (
    DuplicateEntityError,
    SessionProviderPort,
    intercept_db_errors,
    run_db_read,
    run_db_write_result,
)
from seedwork import (
    ConflictError,
    DomainError,
    Result,
    ValidationError,
    normalize_optional_utc,
)
from sharding.adapters.models import (
    ControlDatabaseShardRecord,
    ControlTenantRecord,
    ControlTenantShardBindingRecord,
    ControlVirtualBucketAssignmentRecord,
)


def _utc_clock() -> datetime:
    return datetime.now(UTC)


def _shard_to_spec(row: ControlDatabaseShardRecord) -> ShardRegistrationSpec:
    return ShardRegistrationSpec(
        shard_id=row.id,
        shard_name=row.name,
        writer_dsn=row.writer_dsn,
        reader_dsn=row.reader_dsn,
        routing_strategy=ShardPlacementStrategy(row.routing_strategy),
        status=ShardState(row.status),
        created_at_utc=row.created_at_utc,
        updated_at_utc=row.updated_at_utc,
    )


class SqlAlchemyShardPlacementAdapter(ShardPlacementPort):
    """Writes/reads shard topology in Control Plane DB tables owned by ``sharding``."""

    def __init__(
        self,
        *,
        control_plane_db: SessionProviderPort,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._db = control_plane_db
        self._clock = clock

    async def register_shard(
        self,
        *,
        shard_id: str,
        shard_name: str,
        writer_dsn: str,
        reader_dsn: str,
        routing_strategy: ShardPlacementStrategy,
        status: ShardState,
    ) -> Result[ShardRegistrationSpec, DomainError]:
        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()

        async def _op(session: AsyncSession) -> Result[ShardRegistrationSpec, DomainError]:
            try:
                async with intercept_db_errors():
                    existing = await session.get(ControlDatabaseShardRecord, shard_id)
                    if existing is None:
                        record = ControlDatabaseShardRecord(
                            id=shard_id,
                            name=shard_name,
                            writer_dsn=writer_dsn,
                            reader_dsn=reader_dsn,
                            routing_strategy=routing_strategy.value,
                            status=status.value,
                            created_at_utc=now,
                            updated_at_utc=now,
                        )
                        session.add(record)
                        await session.flush()
                        return Result.ok(_shard_to_spec(record))
                    existing.name = shard_name
                    existing.writer_dsn = writer_dsn
                    existing.reader_dsn = reader_dsn
                    existing.routing_strategy = routing_strategy.value
                    existing.status = status.value
                    existing.updated_at_utc = now
                    await session.flush()
                    return Result.ok(_shard_to_spec(existing))
            except DuplicateEntityError as exc:
                return Result.fail(ConflictError(code="SHARD_CONFLICT", message=str(exc)))

        return await run_db_write_result(self._db, _op)

    async def get_shard(self, shard_id: str) -> ShardRegistrationSpec | None:
        clean = shard_id.strip()
        if not clean:
            return None

        async def _op(session: AsyncSession) -> ShardRegistrationSpec | None:
            row = await session.get(ControlDatabaseShardRecord, clean)
            return _shard_to_spec(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def list_shards(self) -> tuple[ShardRegistrationSpec, ...]:
        async def _op(session: AsyncSession) -> tuple[ShardRegistrationSpec, ...]:
            stmt = select(ControlDatabaseShardRecord).order_by(ControlDatabaseShardRecord.id.asc())
            rows = (await session.execute(stmt)).scalars().all()
            return tuple(_shard_to_spec(r) for r in rows)

        return await run_db_read(self._db, _op)

    async def assign_virtual_buckets(
        self,
        *,
        app_slug: str,
        ranges: Sequence[BucketRangeSpec],
    ) -> Result[tuple[BucketRangeSpec, ...], DomainError]:
        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        clean_app = app_slug.strip().lower()

        async def _op(session: AsyncSession) -> Result[tuple[BucketRangeSpec, ...], DomainError]:
            try:
                async with intercept_db_errors():
                    await session.execute(
                        delete(ControlVirtualBucketAssignmentRecord).where(
                            ControlVirtualBucketAssignmentRecord.app_slug == clean_app
                        )
                    )
                    for r in ranges:
                        session.add(
                            ControlVirtualBucketAssignmentRecord(
                                id=r.assignment_id,
                                app_slug=clean_app,
                                bucket_start=r.bucket_start,
                                bucket_end=r.bucket_end,
                                shard_id=r.shard_id,
                                created_at_utc=now,
                                updated_at_utc=now,
                            )
                        )
                    await session.flush()
                    return Result.ok(tuple(ranges))
            except DuplicateEntityError as exc:
                return Result.fail(
                    ConflictError(code="BUCKET_ASSIGNMENT_CONFLICT", message=str(exc))
                )

        return await run_db_write_result(self._db, _op)

    async def bind_tenant_to_shard(
        self,
        *,
        tenant_id: str,
        app_slug: str,
        root_org_unit_id: str,
        shard_id: str,
        tenant_status: TenantRoutingStatus = TenantRoutingStatus.ACTIVE,
        binding_status: ShardState = ShardState.ACTIVE,
    ) -> Result[None, DomainError]:
        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        clean_tid = tenant_id.strip()
        clean_app = app_slug.strip().lower()
        if not clean_tid or not clean_app or not shard_id.strip():
            return Result.fail(
                ValidationError(
                    code="INVALID_SHARD_BINDING",
                    message="tenant_id, app_slug, and shard_id are required.",
                )
            )

        async def _op(session: AsyncSession) -> Result[None, DomainError]:
            try:
                async with intercept_db_errors():
                    tenant_row = await session.get(ControlTenantRecord, (clean_tid, clean_app))
                    if tenant_row is None:
                        session.add(
                            ControlTenantRecord(
                                tenant_id=clean_tid,
                                app_slug=clean_app,
                                root_org_unit_id=root_org_unit_id,
                                shard_id=shard_id,
                                status=tenant_status.value,
                                created_at_utc=now,
                                updated_at_utc=now,
                            )
                        )
                    else:
                        tenant_row.shard_id = shard_id
                        tenant_row.status = tenant_status.value
                        tenant_row.updated_at_utc = now

                    binding_row = await session.get(
                        ControlTenantShardBindingRecord, (clean_tid, clean_app)
                    )
                    if binding_row is None:
                        session.add(
                            ControlTenantShardBindingRecord(
                                tenant_id=clean_tid,
                                app_slug=clean_app,
                                shard_id=shard_id,
                                status=binding_status.value,
                                created_at_utc=now,
                                updated_at_utc=now,
                            )
                        )
                    else:
                        binding_row.shard_id = shard_id
                        binding_row.status = binding_status.value
                        binding_row.updated_at_utc = now

                    await session.flush()
                    return Result.ok(None)
            except DuplicateEntityError as exc:
                return Result.fail(ConflictError(code="SHARD_BINDING_CONFLICT", message=str(exc)))

        return await run_db_write_result(self._db, _op)

    async def update_tenant_routing_state(
        self,
        *,
        tenant_id: str,
        tenant_status: TenantRoutingStatus,
        binding_status: ShardState,
    ) -> Result[None, DomainError]:
        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        clean_tid = tenant_id.strip()

        async def _op(session: AsyncSession) -> Result[None, DomainError]:
            try:
                async with intercept_db_errors():
                    await session.execute(
                        update(ControlTenantRecord)
                        .where(ControlTenantRecord.tenant_id == clean_tid)
                        .values(status=tenant_status.value, updated_at_utc=now)
                    )
                    await session.execute(
                        update(ControlTenantShardBindingRecord)
                        .where(ControlTenantShardBindingRecord.tenant_id == clean_tid)
                        .values(status=binding_status.value, updated_at_utc=now)
                    )
                    await session.flush()
                    return Result.ok(None)
            except DuplicateEntityError as exc:
                return Result.fail(ConflictError(code="SHARD_STATE_CONFLICT", message=str(exc)))

        return await run_db_write_result(self._db, _op)


__all__ = ["SqlAlchemyShardPlacementAdapter"]
