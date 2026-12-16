"""Explicit SQLAlchemy Data Mapper repository for delivery_ledger."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import Select, select
from sqlalchemy.dialects.postgresql import Insert as PgInsert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider, run_db_read, run_db_write_result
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
from delivery_ledger.ports import DeliveryLedgerRepositoryPort
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)

_MAX_SOURCE_REF_LIMIT = 5000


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
        .on_conflict_do_nothing(index_elements=["idempotency_key"])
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


class SqlAlchemyDeliveryLedgerRepository(DeliveryLedgerRepositoryPort):
    """PostgreSQL Two-Phase Outbound Delivery Ledger repository with atomic unique-key claims."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        record = await self._session.get(DeliveryLedgerRecord, delivery_id.strip())
        return None if record is None else delivery_ledger_to_domain(record)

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


class DatabaseProviderDeliveryLedgerRepository(DeliveryLedgerRepositoryPort):
    """Session-per-operation DeliveryLedgerRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).get_by_id(delivery_id),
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
