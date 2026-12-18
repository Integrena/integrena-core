"""Shared canonical JSON SHA-256 + idempotency check helpers for Control Plane use cases."""

from __future__ import annotations

import hashlib
import json

from control_plane.domain import IdempotencyRecord
from control_plane.ports import IdempotencyRepositoryPort
from seedwork import ConflictError, DomainError, JsonDict, Result


def compute_payload_sha256(payload: JsonDict) -> str:
    """Compute a deterministic lowercase SHA-256 hex digest over sorted JSON fields."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


async def check_idempotency(
    repo: IdempotencyRepositoryPort,
    *,
    scope_key: str,
    operation: str,
    idempotency_key: str,
    request_sha256: str,
) -> Result[IdempotencyRecord | None, DomainError]:
    """Return existing record on exact hash match or ConflictError on payload mismatch."""
    existing = await repo.get(
        scope_key=scope_key,
        operation=operation,
        idempotency_key=idempotency_key,
    )
    if existing is None:
        return Result.ok(None)
    if existing.request_payload_sha256 != request_sha256:
        return Result.fail(
            ConflictError(
                code="IDEMPOTENCY_KEY_PAYLOAD_MISMATCH",
                message=(
                    f"Idempotency key '{idempotency_key}' for '{operation}' "
                    "was already used with a different request payload."
                ),
            )
        )
    return Result.ok(existing)


__all__ = ["check_idempotency", "compute_payload_sha256"]
