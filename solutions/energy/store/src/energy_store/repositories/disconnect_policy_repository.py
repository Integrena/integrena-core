"""Typed Energy DisconnectPolicy adapter over generic platform/policies + Utility Calendar repository."""

from __future__ import annotations

from datetime import date

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DatabaseError, DuplicateEntityError
from database.interceptors import intercept_db_errors
from energy_canonical import (
    CalendarEventKind,
    DisconnectPolicy,
    DisconnectPolicyRepositoryPort,
    UtilityCalendarEvent,
)
from energy_store.models import UtilityCalendarEventRecord
from energy_store.policy_schemas import ENERGY_REMOTE_DISCONNECT_POLICY_TYPE
from policies import Policy, PolicyRecord, SqlAlchemyPolicyRepository, policy_to_domain
from seedwork import ConflictError, DomainError, Result, ValidationError


def calendar_event_to_domain(record: UtilityCalendarEventRecord) -> UtilityCalendarEvent:
    return UtilityCalendarEvent(
        id=record.id,
        event_date=record.event_date,
        kind=CalendarEventKind(record.kind),
        name=record.name,
        scope_feeder_id=record.scope_feeder_id,
        is_active=record.is_active,
        created_at_utc=record.created_at_utc,
    )


def calendar_event_to_record(event: UtilityCalendarEvent) -> UtilityCalendarEventRecord:
    return UtilityCalendarEventRecord(
        id=event.id,
        event_date=event.event_date,
        kind=event.kind.value,
        name=event.name,
        scope_feeder_id=event.scope_feeder_id,
        is_active=event.is_active,
        created_at_utc=event.created_at_utc,
    )


def _generic_policy_to_disconnect(policy: Policy) -> DisconnectPolicy:
    parsed = DisconnectPolicy.from_config_dict(
        policy.config_json,
        policy_key=policy.policy_key,
        policy_id=policy.id,
        updated_by=policy.updated_by,
        now_utc=policy.updated_at_utc,
    )
    if parsed.is_err:
        raise ValueError(
            f"Corrupted remote disconnect policy '{policy.policy_key}': {parsed.unwrap_err().message}"
        )
    return parsed.unwrap()


class SqlAlchemyDisconnectPolicyRepository(DisconnectPolicyRepositoryPort):
    """Typed Energy adapter reading/writing remote disconnect policies in generic `policies` table."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._policies = SqlAlchemyPolicyRepository(session)

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None:
        generic = await self._policies.get_by_key(policy_key)
        if (
            generic is None
            or generic.policy_type != ENERGY_REMOTE_DISCONNECT_POLICY_TYPE
            or not generic.is_active
        ):
            return None
        return _generic_policy_to_disconnect(generic)

    async def save_policy(self, policy: DisconnectPolicy) -> Result[DisconnectPolicy, DomainError]:
        stmt = (
            select(PolicyRecord)
            .where(
                or_(
                    PolicyRecord.id == policy.id,
                    PolicyRecord.policy_key == policy.policy_key,
                )
            )
            .order_by(PolicyRecord.id.asc())
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing_rows = (await self._session.execute(stmt)).scalars().all()
        if len(existing_rows) > 1:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_POLICY",
                    message=f"Policy '{policy.policy_key}' conflicts with an existing row.",
                    remediation_hint="Update the existing policy without duplicating policy_key.",
                )
            )
        existing = policy_to_domain(existing_rows[0]) if existing_rows else None
        if existing is None:
            created_res = Policy.create(
                policy_id=policy.id,
                policy_key=policy.policy_key,
                name=policy.policy_key.replace("_", " ").replace("-", " ").title(),
                policy_type=ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
                config_json=policy.to_config_dict(),
                updated_by=policy.updated_by,
                now_utc=policy.updated_at_utc,
            )
            if created_res.is_err:
                return Result.fail(created_res.unwrap_err())
            target = created_res.unwrap()
        else:
            if existing.policy_type != ENERGY_REMOTE_DISCONNECT_POLICY_TYPE:
                return Result.fail(
                    ConflictError(
                        code="POLICY_TYPE_MISMATCH",
                        message=(
                            f"Policy '{existing.policy_key}' has policy_type "
                            f"'{existing.policy_type}', not '{ENERGY_REMOTE_DISCONNECT_POLICY_TYPE}'."
                        ),
                        remediation_hint="Use a distinct policy_key for remote disconnect policies.",
                    )
                )
            if existing.policy_key != policy.policy_key:
                return Result.fail(
                    ConflictError(
                        code="DISCONNECT_POLICY_KEY_IMMUTABLE",
                        message=(
                            f"Disconnect policy '{existing.id}' already uses policy_key "
                            f"'{existing.policy_key}' and cannot be renamed to '{policy.policy_key}'."
                        ),
                        remediation_hint="Create a new policy for a distinct policy_key.",
                    )
                )
            if not existing.is_active:
                return Result.fail(
                    ConflictError(
                        code="POLICY_INACTIVE",
                        message=f"Disconnect policy '{existing.policy_key}' is inactive and cannot be updated.",
                        remediation_hint="Reactivate the policy explicitly via the generic Policy Registry before updating.",
                    )
                )
            upd_res = existing.update(
                config_json=policy.to_config_dict(),
                updated_by=policy.updated_by,
                now_utc=policy.updated_at_utc,
            )
            if upd_res.is_err:
                return Result.fail(upd_res.unwrap_err())
            target = upd_res.unwrap()

        saved_res = await self._policies.save(target)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(_generic_policy_to_disconnect(saved_res.unwrap()))

    async def list_calendar_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
    ) -> tuple[UtilityCalendarEvent, ...]:
        stmt = select(UtilityCalendarEventRecord).order_by(
            UtilityCalendarEventRecord.event_date.asc(),
            UtilityCalendarEventRecord.name.asc(),
            UtilityCalendarEventRecord.id.asc(),
        )
        if active_only:
            stmt = stmt.where(UtilityCalendarEventRecord.is_active.is_(True))
        if start_date is not None:
            stmt = stmt.where(UtilityCalendarEventRecord.event_date >= start_date)
        if end_date is not None:
            stmt = stmt.where(UtilityCalendarEventRecord.event_date <= end_date)
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(calendar_event_to_domain(r) for r in rows)

    async def save_calendar_event(
        self, event: UtilityCalendarEvent
    ) -> Result[UtilityCalendarEvent, DomainError]:
        existing = (
            await self._session.execute(
                select(UtilityCalendarEventRecord)
                .where(UtilityCalendarEventRecord.id == event.id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = calendar_event_to_record(event)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(calendar_event_to_domain(record))
                existing.event_date = event.event_date
                existing.kind = event.kind.value
                existing.name = event.name
                existing.scope_feeder_id = event.scope_feeder_id
                existing.is_active = event.is_active
                await self._session.flush()
                return Result.ok(calendar_event_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_CALENDAR_EVENT",
                    message=f"Utility calendar event '{event.id}' already exists.",
                    remediation_hint="Retry or update the existing calendar event.",
                )
            )
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_CALENDAR_EVENT_STATE",
                    message=f"Utility calendar event violated database constraints: {exc}",
                    remediation_hint="Verify calendar event kind and name.",
                )
            )

    async def delete_calendar_event(self, event_id: str) -> Result[bool, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = (
                    await self._session.execute(
                        select(UtilityCalendarEventRecord)
                        .where(UtilityCalendarEventRecord.id == event_id.strip())
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                ).scalar_one_or_none()
                if existing is None:
                    return Result.ok(False)
                await self._session.delete(existing)
                await self._session.flush()
                return Result.ok(True)
        except DatabaseError as exc:
            return Result.fail(
                ConflictError(
                    code="CALENDAR_EVENT_DELETE_FAILED",
                    message=f"Could not delete calendar event '{event_id}': {exc}",
                    remediation_hint="Retry deleting the calendar event.",
                )
            )
