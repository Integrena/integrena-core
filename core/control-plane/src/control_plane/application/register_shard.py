"""Use Case for registering physical Data Plane PostgreSQL shards."""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlsplit

from control_plane.domain import ShardPlacementStrategy, ShardRegistrationSpec, ShardState
from control_plane.ports import ShardPlacementPort
from seedwork import DomainError, Result, ValidationError

_ALLOWED_PG_SCHEMES = frozenset({"postgresql", "postgresql+asyncpg", "postgres"})


def _validate_pg_dsn(raw_dsn: str, *, field_name: str) -> Result[str, DomainError]:
    clean = raw_dsn.strip()
    if not clean:
        return Result.fail(
            ValidationError(code="INVALID_SHARD_SPEC", message=f"{field_name} is required.")
        )
    parsed = urlsplit(clean)
    if parsed.scheme.lower() not in _ALLOWED_PG_SCHEMES or not parsed.netloc:
        return Result.fail(
            ValidationError(
                code="INVALID_SHARD_DSN",
                message=f"{field_name} must use a PostgreSQL DSN scheme with a valid host.",
            )
        )
    return Result.ok(clean)


@dataclass(frozen=True)
class RegisterDatabaseShardCommand:
    """Co-located CQRS command registering or updating a physical PostgreSQL shard."""

    shard_id: str
    shard_name: str
    writer_dsn: str
    reader_dsn: str
    routing_strategy: ShardPlacementStrategy = ShardPlacementStrategy.TENANT_REGISTRY
    status: ShardState = ShardState.ACTIVE


class RegisterDatabaseShardUseCase:
    """Registers physical Data Plane shards in Control Plane topology."""

    def __init__(self, *, shard_placement: ShardPlacementPort) -> None:
        self._placement = shard_placement

    async def execute(
        self, command: RegisterDatabaseShardCommand
    ) -> Result[ShardRegistrationSpec, DomainError]:
        clean_id = command.shard_id.strip()
        clean_name = command.shard_name.strip()
        if not clean_id or not clean_name:
            return Result.fail(
                ValidationError(
                    code="INVALID_SHARD_SPEC",
                    message="shard_id and shard_name are required.",
                )
            )
        w_res = _validate_pg_dsn(command.writer_dsn, field_name="writer_dsn")
        if w_res.is_err:
            return Result.fail(w_res.unwrap_err())
        r_res = _validate_pg_dsn(command.reader_dsn, field_name="reader_dsn")
        if r_res.is_err:
            return Result.fail(r_res.unwrap_err())
        return await self._placement.register_shard(
            shard_id=clean_id,
            shard_name=clean_name,
            writer_dsn=w_res.unwrap(),
            reader_dsn=r_res.unwrap(),
            routing_strategy=command.routing_strategy,
            status=command.status,
        )


__all__ = ["RegisterDatabaseShardCommand", "RegisterDatabaseShardUseCase"]
