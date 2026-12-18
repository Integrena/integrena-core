"""Explicit SQLAlchemy Data Mapper repository for delivery_ledger."""

from __future__ import annotations

import json
import math
from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import ColumnElement, Select, desc, func, or_, select
from sqlalchemy.dialects.postgresql import Insert as PgInsert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort, run_db_read, run_db_write_result
from database.exceptions import DatabaseError, DuplicateEntityError
from database.interceptors import intercept_db_errors
from delivery_ledger.domain import (
    DEFAULT_DELIVERY_LEASE_SECONDS,
    DeliveryClaimOutcome,
    DeliveryClaimResult,
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
    IdempotencyPayloadMismatchError,
)
from delivery_ledger.models import DeliveryLedgerRecord
from delivery_ledger.ports import DeliveryLedgerQueryPort, DeliveryLedgerRepositoryPort
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    require_aware_utc,
)

_MAX_SOURCE_REF_LIMIT = 5000
_ID_CHUNK_SIZE = 5000
_MAX_MATCH_QUERIES = 200
_MAX_PAYLOAD_PATTERNS = 16
_MAX_PAYLOAD_PATTERN_BYTES = 4096
_MAX_PAYLOAD_PATTERN_DEPTH = 8


def _validate_jsonb_containment_pattern(value: object, *, depth: int) -> None:
    """Reject empty, non-finite, NUL-containing, or scalar-less JSONB containment patterns."""
    if depth > _MAX_PAYLOAD_PATTERN_DEPTH:
        raise ValueError(
            f"payload_patterns nesting depth must not exceed {_MAX_PAYLOAD_PATTERN_DEPTH}"
        )
    if depth == 0 and not isinstance(value, dict):
        raise ValueError("Each payload pattern must be a JSON object mapping")
    if isinstance(value, dict):
        if not value:
            raise ValueError("payload_patterns must not contain an empty mapping")
        for key, item in value.items():
            if not isinstance(key, str) or not key.strip() or "\x00" in key:
                raise ValueError(
                    "payload_patterns mapping keys must be non-empty strings without NUL bytes"
                )
            _validate_jsonb_containment_pattern(item, depth=depth + 1)
        return
    if isinstance(value, list):
        if not value:
            raise ValueError("payload_patterns must not contain an empty list")
        for item in value:
            _validate_jsonb_containment_pattern(item, depth=depth + 1)
        return
    if isinstance(value, bool):
        return
    if isinstance(value, int):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("payload_patterns must not contain non-finite floats (NaN/Infinity)")
        return
    if isinstance(value, str):
        if "\x00" in value:
            raise ValueError("payload_patterns string values must not contain NUL bytes")
        return
    raise ValueError(
        "payload_patterns leaf values must be concrete JSON scalars (str, int, float, or bool)"
    )


def _validate_pagination(limit: int, offset: int = 0) -> tuple[int, int]:
    if isinstance(limit, bool) or limit <= 0 or limit > 500:
        raise ValueError("limit must be an int between 1 and 500")
    if isinstance(offset, bool) or offset < 0:
        raise ValueError("offset must be a non-negative int")
    return (limit, offset)


def _require_aware_utc_or_raise(ts: datetime | None, *, field_name: str) -> datetime | None:
    if ts is None:
        return None
    err = require_aware_utc(ts, field_name)
    if err is not None:
        raise ValueError(err.message)
    return ts


def _build_delivery_predicates(
    *,
    target_system: str | None = None,
    status: DeliveryStatus | str | None = None,
    correlation_id: str | None = None,
    external_ack_id: str | None = None,
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if target_system and target_system.strip():
        predicates.append(
            func.lower(DeliveryLedgerRecord.target_system) == target_system.strip().lower()
        )
    if status is not None:
        status_val = status.value if isinstance(status, DeliveryStatus) else status.strip().upper()
        if status_val:
            predicates.append(DeliveryLedgerRecord.status == status_val)
    if correlation_id and correlation_id.strip():
        predicates.append(DeliveryLedgerRecord.correlation_id == correlation_id.strip())
    if external_ack_id and external_ack_id.strip():
        predicates.append(DeliveryLedgerRecord.external_ack_id == external_ack_id.strip())
    safe_from = _require_aware_utc_or_raise(from_utc, field_name="from_utc")
    safe_to = _require_aware_utc_or_raise(to_utc, field_name="to_utc")
    if safe_from is not None:
        predicates.append(DeliveryLedgerRecord.created_at_utc >= safe_from)
    if safe_to is not None:
        predicates.append(DeliveryLedgerRecord.created_at_utc <= safe_to)
    return predicates


def delivery_ledger_to_domain(record: DeliveryLedgerRecord) -> DeliveryLedgerEntry:
    return DeliveryLedgerEntry(
        id=record.id,
        idempotency_key=record.idempotency_key,
        target_system=record.target_system,
        transport=DeliveryTransport(record.transport),
        source_ref_type=record.source_ref_type,
        source_ref_id=record.source_ref_id,
        status=DeliveryStatus(record.status),
        attempt_count=record.attempt_count,
        payload_sha256=record.payload_sha256,
        record_count=record.record_count,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
        correlation_id=record.correlation_id,
        lease_expires_at_utc=record.lease_expires_at_utc,
        http_status_code=record.http_status_code,
        external_ack_id=record.external_ack_id,
        request_payload_json=(
            dict(record.request_payload_json) if record.request_payload_json is not None else None
        ),
        response_payload_json=(
            dict(record.response_payload_json) if record.response_payload_json is not None else None
        ),
        outbound_payload_uri=record.outbound_payload_uri,
        error_code=record.error_code,
        error_detail=record.error_detail,
        delivered_at_utc=record.delivered_at_utc,
    )


def delivery_ledger_to_record(entry: DeliveryLedgerEntry) -> DeliveryLedgerRecord:
    return DeliveryLedgerRecord(
        id=entry.id,
        idempotency_key=entry.idempotency_key,
        target_system=entry.target_system,
        transport=entry.transport.value,
        source_ref_type=str(entry.source_ref_type),
        source_ref_id=entry.source_ref_id,
        correlation_id=entry.correlation_id,
        status=entry.status.value,
        attempt_count=entry.attempt_count,
        lease_expires_at_utc=entry.lease_expires_at_utc,
        http_status_code=entry.http_status_code,
        external_ack_id=entry.external_ack_id,
        payload_sha256=entry.payload_sha256,
        request_payload_json=(
            dict(entry.request_payload_json) if entry.request_payload_json is not None else None
        ),
        response_payload_json=(
            dict(entry.response_payload_json) if entry.response_payload_json is not None else None
        ),
        outbound_payload_uri=entry.outbound_payload_uri,
        error_code=entry.error_code,
        error_detail=entry.error_detail,
        record_count=entry.record_count,
        created_at_utc=entry.created_at_utc,
        updated_at_utc=entry.updated_at_utc,
        delivered_at_utc=entry.delivered_at_utc,
    )


def delivery_not_found_error(delivery_id: str) -> DomainError:
    return NotFoundError(
        code="DELIVERY_NOT_FOUND",
        message=f"Delivery ledger entry '{delivery_id}' does not exist.",
        remediation_hint="Run Phase 1 claim_in_flight before finalizing.",
    )


def validate_delivery_final_input(entry: DeliveryLedgerEntry) -> DomainError | None:
    if entry.status is DeliveryStatus.IN_FLIGHT:
        return ValidationError(
            code="INVALID_DELIVERY_TRANSITION",
            message="update_final() cannot transition a delivery ledger row back to IN_FLIGHT.",
            remediation_hint="Use claim_in_flight() to reclaim FAILED/RETRYING rows.",
        )
    return None


def validate_delivery_claim_input(
    entry: DeliveryLedgerEntry, *, now_utc: datetime | None
) -> Result[datetime, DomainError]:
    if entry.status is not DeliveryStatus.IN_FLIGHT:
        return Result.fail(
            ValidationError(
                code="INVALID_CLAIM_STATE",
                message="Phase 1 claim_in_flight requires DeliveryStatus.IN_FLIGHT.",
                remediation_hint="Construct entry via DeliveryLedgerEntry.in_flight(...).",
            )
        )
    ts_candidate = now_utc if now_utc is not None else entry.created_at_utc
    if ts_candidate.tzinfo is None or ts_candidate.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="NAIVE_TIMESTAMP",
                message="now_utc must be timezone-aware UTC.",
                remediation_hint="Pass an explicit UTC datetime to claim_in_flight().",
            )
        )
    return Result.ok(ts_candidate.astimezone(UTC))


def build_delivery_by_key_stmt(idempotency_key: str) -> Select[DeliveryLedgerRecord]:
    return select(DeliveryLedgerRecord).where(
        DeliveryLedgerRecord.idempotency_key == idempotency_key.strip()
    )


def build_delivery_by_source_ref_stmt(
    *, source_ref_type: str, source_ref_id: str, limit: int = 500
) -> Select[DeliveryLedgerRecord]:
    bounded = max(1, min(limit, _MAX_SOURCE_REF_LIMIT))
    return (
        select(DeliveryLedgerRecord)
        .where(
            DeliveryLedgerRecord.source_ref_type == str(source_ref_type).strip().upper(),
            DeliveryLedgerRecord.source_ref_id == source_ref_id.strip(),
        )
        .order_by(DeliveryLedgerRecord.created_at_utc.asc())
        .limit(bounded)
    )


def build_delivery_insert_stmt(entry: DeliveryLedgerEntry) -> PgInsert:
    return (
        pg_insert(DeliveryLedgerRecord)
        .values(
            id=entry.id,
            idempotency_key=entry.idempotency_key,
            target_system=entry.target_system,
            transport=entry.transport.value,
            source_ref_type=str(entry.source_ref_type),
            source_ref_id=entry.source_ref_id,
            correlation_id=entry.correlation_id,
            status=entry.status.value,
            attempt_count=entry.attempt_count,
            lease_expires_at_utc=entry.lease_expires_at_utc,
            http_status_code=entry.http_status_code,
            external_ack_id=entry.external_ack_id,
            payload_sha256=entry.payload_sha256,
            request_payload_json=(
                dict(entry.request_payload_json) if entry.request_payload_json is not None else None
            ),
            response_payload_json=(
                dict(entry.response_payload_json)
                if entry.response_payload_json is not None
                else None
            ),
            outbound_payload_uri=entry.outbound_payload_uri,
            error_code=entry.error_code,
            error_detail=entry.error_detail,
            record_count=entry.record_count,
            created_at_utc=entry.created_at_utc,
            updated_at_utc=entry.updated_at_utc,
            delivered_at_utc=entry.delivered_at_utc,
        )
        .on_conflict_do_nothing(constraint="uq_delivery_ledger_idempotency_key")
    )


def build_lock_delivery_by_key_stmt(idempotency_key: str) -> Select[DeliveryLedgerRecord]:
    return (
        select(DeliveryLedgerRecord)
        .where(DeliveryLedgerRecord.idempotency_key == idempotency_key)
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def build_lock_delivery_by_id_stmt(delivery_id: str) -> Select[DeliveryLedgerRecord]:
    return (
        select(DeliveryLedgerRecord)
        .where(DeliveryLedgerRecord.id == delivery_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def evaluate_existing_delivery_claim(
    existing: DeliveryLedgerRecord,
    incoming: DeliveryLedgerEntry,
    *,
    current_utc: datetime,
) -> Result[DeliveryClaimResult, DomainError]:
    if (
        existing.payload_sha256 != incoming.payload_sha256
        or existing.target_system != incoming.target_system
    ):
        return Result.fail(
            IdempotencyPayloadMismatchError(
                code="IDEMPOTENCY_KEY_PAYLOAD_MISMATCH",
                idempotency_key=incoming.idempotency_key,
                message=(
                    f"Idempotency key '{incoming.idempotency_key}' already exists for "
                    f"target='{existing.target_system}', sha256='{existing.payload_sha256}' "
                    f"(incoming target='{incoming.target_system}', sha256='{incoming.payload_sha256}')."
                ),
                remediation_hint="Generate a distinct idempotency_key when payload or target_system changes.",
            )
        )

    existing_domain = delivery_ledger_to_domain(existing)
    if existing_domain.status is DeliveryStatus.DELIVERED:
        return Result.ok(
            DeliveryClaimResult(
                entry=existing_domain,
                outcome=DeliveryClaimOutcome.ALREADY_DELIVERED,
            )
        )

    if existing_domain.status is DeliveryStatus.IN_FLIGHT:
        outcome = (
            DeliveryClaimOutcome.STALE_IN_FLIGHT_REQUIRES_RECONCILIATION
            if existing_domain.is_lease_expired(now_utc=current_utc)
            else DeliveryClaimOutcome.ALREADY_IN_FLIGHT
        )
        return Result.ok(DeliveryClaimResult(entry=existing_domain, outcome=outcome))

    lease_seconds = (
        max(1, int((incoming.lease_expires_at_utc - incoming.created_at_utc).total_seconds()))
        if incoming.lease_expires_at_utc is not None
        else DEFAULT_DELIVERY_LEASE_SECONDS
    )
    reclaimed_res = existing_domain.reclaim_in_flight(
        claimed_at_utc=current_utc,
        lease_seconds=lease_seconds,
        request_payload_json=incoming.request_payload_json,
        outbound_payload_uri=incoming.outbound_payload_uri,
    )
    if reclaimed_res.is_err:
        return Result.fail(reclaimed_res.unwrap_err())
    return Result.ok(
        DeliveryClaimResult(
            entry=reclaimed_res.unwrap(),
            outcome=DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE,
        )
    )


def apply_delivery_reclaim_update(
    existing: DeliveryLedgerRecord, reclaimed: DeliveryLedgerEntry
) -> None:
    existing.status = reclaimed.status.value
    existing.attempt_count = reclaimed.attempt_count
    existing.updated_at_utc = reclaimed.updated_at_utc
    existing.lease_expires_at_utc = reclaimed.lease_expires_at_utc
    existing.http_status_code = None
    existing.external_ack_id = None
    existing.request_payload_json = (
        dict(reclaimed.request_payload_json) if reclaimed.request_payload_json is not None else None
    )
    existing.response_payload_json = None
    existing.outbound_payload_uri = reclaimed.outbound_payload_uri
    existing.error_code = None
    existing.error_detail = None
    existing.delivered_at_utc = None


def validate_delivery_final_update(
    existing: DeliveryLedgerRecord, entry: DeliveryLedgerEntry
) -> DomainError | None:
    if existing.status == DeliveryStatus.DELIVERED.value:
        return ConflictError(
            code="DELIVERY_ALREADY_FINALIZED",
            message=f"Delivery ledger entry '{entry.id}' is already DELIVERED.",
            remediation_hint="Immutable DELIVERED receipts cannot be overwritten.",
        )
    if existing.status != DeliveryStatus.IN_FLIGHT.value:
        return ConflictError(
            code="INVALID_DELIVERY_TRANSITION",
            message=(
                f"Cannot finalize delivery '{entry.id}' from status '{existing.status}' "
                "(must be IN_FLIGHT)."
            ),
            remediation_hint="Re-claim FAILED/RETRYING entries before finalizing.",
        )
    if existing.attempt_count != entry.attempt_count:
        return ConflictError(
            code="STALE_DELIVERY_ATTEMPT",
            message=(
                f"Delivery '{entry.id}' is on attempt {existing.attempt_count}, "
                f"rejecting stale finalization for attempt {entry.attempt_count}."
            ),
            remediation_hint="Discard stale worker attempt; a newer attempt owns the lease.",
        )
    return None


def apply_delivery_final_update(existing: DeliveryLedgerRecord, entry: DeliveryLedgerEntry) -> None:
    existing.status = entry.status.value
    existing.updated_at_utc = entry.updated_at_utc
    existing.lease_expires_at_utc = None
    existing.http_status_code = entry.http_status_code
    existing.external_ack_id = entry.external_ack_id
    existing.response_payload_json = (
        dict(entry.response_payload_json) if entry.response_payload_json is not None else None
    )
    if entry.request_payload_json is not None:
        existing.request_payload_json = dict(entry.request_payload_json)
    existing.outbound_payload_uri = entry.outbound_payload_uri or existing.outbound_payload_uri
    existing.error_code = entry.error_code
    existing.error_detail = entry.error_detail
    existing.delivered_at_utc = entry.delivered_at_utc


class SqlAlchemyDeliveryLedgerRepository(DeliveryLedgerRepositoryPort, DeliveryLedgerQueryPort):
    """PostgreSQL Two-Phase Outbound Delivery Ledger repository with atomic unique-key claims."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        clean_id = delivery_id.strip()
        if not clean_id:
            return None
        record = await self._session.get(DeliveryLedgerRecord, clean_id)
        return None if record is None else delivery_ledger_to_domain(record)

    async def get_by_ids(self, delivery_ids: Sequence[str]) -> tuple[DeliveryLedgerEntry, ...]:
        cleaned = list(dict.fromkeys(d.strip() for d in delivery_ids if d and d.strip()))
        if not cleaned:
            return ()
        entries: list[DeliveryLedgerEntry] = []
        for offset in range(0, len(cleaned), _ID_CHUNK_SIZE):
            chunk = cleaned[offset : offset + _ID_CHUNK_SIZE]
            stmt = select(DeliveryLedgerRecord).where(DeliveryLedgerRecord.id.in_(chunk))
            rows = (await self._session.execute(stmt)).scalars().all()
            entries.extend(delivery_ledger_to_domain(r) for r in rows)
        entries.sort(key=lambda e: (e.created_at_utc, e.id), reverse=True)
        return tuple(entries)

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[DeliveryLedgerEntry, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_delivery_predicates(
            target_system=target_system,
            status=status,
            correlation_id=correlation_id,
            external_ack_id=external_ack_id,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = (
            select(DeliveryLedgerRecord)
            .where(*predicates)
            .order_by(desc(DeliveryLedgerRecord.created_at_utc), desc(DeliveryLedgerRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(delivery_ledger_to_domain(r) for r in rows)

    async def count_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        predicates = _build_delivery_predicates(
            target_system=target_system,
            status=status,
            correlation_id=correlation_id,
            external_ack_id=external_ack_id,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = select(func.count(DeliveryLedgerRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def find_matching_queries(
        self, queries: Sequence[str], *, limit: int = 100
    ) -> tuple[DeliveryLedgerEntry, ...]:
        safe_limit, _ = _validate_pagination(limit, 0)
        cleaned = sorted({q.strip() for q in queries if q and q.strip()})
        if not cleaned:
            return ()
        if len(cleaned) > _MAX_MATCH_QUERIES:
            raise ValueError(f"queries must contain at most {_MAX_MATCH_QUERIES} distinct values")
        stmt = (
            select(DeliveryLedgerRecord)
            .where(
                or_(
                    DeliveryLedgerRecord.id.in_(cleaned),
                    DeliveryLedgerRecord.correlation_id.in_(cleaned),
                    DeliveryLedgerRecord.source_ref_id.in_(cleaned),
                    DeliveryLedgerRecord.external_ack_id.in_(cleaned),
                )
            )
            .order_by(desc(DeliveryLedgerRecord.created_at_utc), desc(DeliveryLedgerRecord.id))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(delivery_ledger_to_domain(r) for r in rows)

    async def find_by_source_ref_type_and_payload_contains(
        self,
        *,
        source_ref_type: str,
        payload_patterns: Sequence[JsonDict],
        limit: int = 25,
    ) -> tuple[DeliveryLedgerEntry, ...]:
        safe_limit, _ = _validate_pagination(limit, 0)
        clean_ref_type = source_ref_type.strip().upper()
        if not clean_ref_type or not payload_patterns:
            return ()
        if len(payload_patterns) > _MAX_PAYLOAD_PATTERNS:
            raise ValueError(
                f"payload_patterns must contain at most {_MAX_PAYLOAD_PATTERNS} patterns"
            )
        containment_checks: list[ColumnElement[bool]] = []
        for pattern in payload_patterns:
            _validate_jsonb_containment_pattern(pattern, depth=0)
            serialized_bytes = len(
                json.dumps(pattern, separators=(",", ":"), allow_nan=False).encode("utf-8")
            )
            if serialized_bytes > _MAX_PAYLOAD_PATTERN_BYTES:
                raise ValueError(
                    f"Each payload pattern must serialize to at most {_MAX_PAYLOAD_PATTERN_BYTES} bytes"
                )
            containment_checks.append(
                DeliveryLedgerRecord.request_payload_json.contains(dict(pattern))
            )
        stmt = (
            select(DeliveryLedgerRecord)
            .where(
                DeliveryLedgerRecord.source_ref_type == clean_ref_type,
                DeliveryLedgerRecord.request_payload_json.is_not(None),
                or_(*containment_checks),
            )
            .order_by(desc(DeliveryLedgerRecord.created_at_utc), desc(DeliveryLedgerRecord.id))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(delivery_ledger_to_domain(r) for r in rows)

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        record = (
            await self._session.execute(build_delivery_by_key_stmt(idempotency_key))
        ).scalar_one_or_none()
        return None if record is None else delivery_ledger_to_domain(record)

    async def list_by_source_ref(
        self,
        *,
        source_ref_type: str,
        source_ref_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        stmt = build_delivery_by_source_ref_stmt(
            source_ref_type=source_ref_type,
            source_ref_id=source_ref_id,
            limit=limit,
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [delivery_ledger_to_domain(row) for row in rows]

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        ts_res = validate_delivery_claim_input(entry, now_utc=now_utc)
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        current_utc = ts_res.unwrap()

        insert_stmt = build_delivery_insert_stmt(entry).returning(DeliveryLedgerRecord)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                inserted = (await self._session.scalars(insert_stmt)).one_or_none()
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_LEDGER_CONFLICT",
                    message=f"DeliveryLedgerEntry id '{entry.id}' conflicts with an existing row.",
                    remediation_hint="Let DeliveryLedgerEntry factory allocate a fresh canonical ID.",
                )
            )
        if inserted is not None:
            return Result.ok(
                DeliveryClaimResult(
                    entry=delivery_ledger_to_domain(inserted),
                    outcome=DeliveryClaimOutcome.CLAIMED_NEW,
                )
            )

        existing = (
            await self._session.execute(build_lock_delivery_by_key_stmt(entry.idempotency_key))
        ).scalar_one_or_none()
        if existing is None:
            return Result.fail(
                TransientError(
                    code="DELIVERY_CLAIM_RACE",
                    message=(
                        f"Conflicting DeliveryLedgerEntry '{entry.idempotency_key}' "
                        "vanished during lock acquisition."
                    ),
                    remediation_hint="Retry DeliveryLedgerEntry operation.",
                )
            )
        eval_res = evaluate_existing_delivery_claim(existing, entry, current_utc=current_utc)
        if eval_res.is_err:
            return eval_res
        claim_result = eval_res.unwrap()
        if claim_result.outcome is not DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE:
            return Result.ok(claim_result)

        try:
            async with self._session.begin_nested(), intercept_db_errors():
                apply_delivery_reclaim_update(existing, claim_result.entry)
                await self._session.flush()
        except DatabaseError as exc:
            self._session.expire(existing)
            return Result.fail(
                ValidationError(
                    code="DELIVERY_RECLAIM_PERSISTENCE_FAILED",
                    message=f"Failed to reclaim DeliveryLedgerEntry '{entry.idempotency_key}': {exc}",
                    remediation_hint="Verify delivery ledger fields satisfy schema constraints.",
                )
            )
        return Result.ok(
            DeliveryClaimResult(
                entry=delivery_ledger_to_domain(existing),
                outcome=DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE,
            )
        )

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        input_err = validate_delivery_final_input(entry)
        if input_err is not None:
            return Result.fail(input_err)
        existing = (
            await self._session.execute(build_lock_delivery_by_id_stmt(entry.id))
        ).scalar_one_or_none()
        if existing is None:
            return Result.fail(delivery_not_found_error(entry.id))
        err = validate_delivery_final_update(existing, entry)
        if err is not None:
            return Result.fail(err)

        try:
            async with self._session.begin_nested(), intercept_db_errors():
                apply_delivery_final_update(existing, entry)
                await self._session.flush()
        except DatabaseError as exc:
            self._session.expire(existing)
            return Result.fail(
                ValidationError(
                    code="DELIVERY_FINALIZE_PERSISTENCE_FAILED",
                    message=f"Failed to finalize DeliveryLedgerEntry '{entry.id}': {exc}",
                    remediation_hint="Verify delivery ledger fields satisfy schema constraints.",
                )
            )
        return Result.ok(delivery_ledger_to_domain(existing))


class DatabaseProviderDeliveryLedgerRepository(
    DeliveryLedgerRepositoryPort, DeliveryLedgerQueryPort
):
    """Session-per-operation DeliveryLedgerRepositoryPort backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).get_by_id(delivery_id),
        )

    async def get_by_ids(self, delivery_ids: Sequence[str]) -> tuple[DeliveryLedgerEntry, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).get_by_ids(delivery_ids),
        )

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[DeliveryLedgerEntry, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).list_deliveries(
                target_system=target_system,
                status=status,
                correlation_id=correlation_id,
                external_ack_id=external_ack_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            ),
        )

    async def count_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).count_deliveries(
                target_system=target_system,
                status=status,
                correlation_id=correlation_id,
                external_ack_id=external_ack_id,
                from_utc=from_utc,
                to_utc=to_utc,
            ),
        )

    async def find_matching_queries(
        self, queries: Sequence[str], *, limit: int = 100
    ) -> tuple[DeliveryLedgerEntry, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).find_matching_queries(
                queries, limit=limit
            ),
        )

    async def find_by_source_ref_type_and_payload_contains(
        self,
        *,
        source_ref_type: str,
        payload_patterns: Sequence[JsonDict],
        limit: int = 25,
    ) -> tuple[DeliveryLedgerEntry, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(
                s
            ).find_by_source_ref_type_and_payload_contains(
                source_ref_type=source_ref_type,
                payload_patterns=payload_patterns,
                limit=limit,
            ),
        )

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).get_by_idempotency_key(idempotency_key),
        )

    async def list_by_source_ref(
        self,
        *,
        source_ref_type: str,
        source_ref_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).list_by_source_ref(
                source_ref_type=source_ref_type,
                source_ref_id=source_ref_id,
                limit=limit,
            ),
        )

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).claim_in_flight(entry, now_utc=now_utc),
        )

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDeliveryLedgerRepository(s).update_final(entry)
        )
