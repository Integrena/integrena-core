"""Explicit SQLAlchemy Data Mapper repository for Disconnect Policies & Utility Calendar Events."""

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
    HappyHourBlackout,
    UtilityCalendarEvent,
)
from energy_store.models import DisconnectPolicyRecord, UtilityCalendarEventRecord
from seedwork import ConflictError, DomainError, JsonDict, Result, ValidationError


def _blackouts_to_domain(raw_list: list[JsonDict]) -> tuple[HappyHourBlackout, ...]:
    items: list[HappyHourBlackout] = []
    for idx, entry in enumerate(raw_list):
        start_val = entry.get("start_local")
        end_val = entry.get("end_local")
        label_val = entry.get("label")
        if (
            not isinstance(start_val, str)
            or not isinstance(end_val, str)
            or not isinstance(label_val, str)
        ):
            raise ValueError(
                f"Corrupted happy_hour_blackouts entry at index {idx}: "
                "expected string start_local, end_local, and label."
            )
        created = HappyHourBlackout.create(
            start_local=start_val,
            end_local=end_val,
            label=label_val,
        )
        if created.is_err:
            raise ValueError(
                f"Corrupted happy_hour_blackouts entry at index {idx}: {created.unwrap_err().message}"
            )
        items.append(created.unwrap())
    return tuple(items)


def _weekdays_to_domain(raw_days: list[int]) -> tuple[int, ...]:
    days: list[int] = []
    for d in raw_days:
        if isinstance(d, bool) or not isinstance(d, int) or not (0 <= d <= 6):
            raise ValueError(f"Corrupted allowed_weekdays entry: {d!r}")
        days.append(d)
    if not days:
        raise ValueError("Corrupted disconnect_policies row: allowed_weekdays is empty.")
    return tuple(sorted(set(days)))


def _blackouts_to_json(blackouts: tuple[HappyHourBlackout, ...]) -> list[JsonDict]:
    return [
        {
            "start_local": hh.start_local,
            "end_local": hh.end_local,
            "label": hh.label,
        }
        for hh in blackouts
    ]


def disconnect_policy_to_domain(record: DisconnectPolicyRecord) -> DisconnectPolicy:
    return DisconnectPolicy(
        id=record.id,
        policy_key=record.policy_key,
        iana_timezone=record.iana_timezone,
        allowed_weekdays=_weekdays_to_domain(record.allowed_weekdays),
        allowed_window_start_local=record.allowed_window_start_local,
        allowed_window_end_local=record.allowed_window_end_local,
        friday_cutoff_local=record.friday_cutoff_local,
        happy_hour_blackouts=_blackouts_to_domain(record.happy_hour_blackouts),
        block_holidays=record.block_holidays,
        block_day_before_holiday=record.block_day_before_holiday,
        block_moratoriums=record.block_moratoriums,
        require_payment_recheck=record.require_payment_recheck,
        block_life_support=record.block_life_support,
        block_critical_consumers=record.block_critical_consumers,
        block_active_dispute=record.block_active_dispute,
        block_active_outage=record.block_active_outage,
        default_command_ttl_minutes=record.default_command_ttl_minutes,
        cancel_hes_on_expiry=record.cancel_hes_on_expiry,
        max_commands_per_hes_per_min=record.max_commands_per_hes_per_min,
        updated_by=record.updated_by,
        updated_at_utc=record.updated_at_utc,
    )


def disconnect_policy_to_record(policy: DisconnectPolicy) -> DisconnectPolicyRecord:
    return DisconnectPolicyRecord(
        id=policy.id,
        policy_key=policy.policy_key,
        iana_timezone=policy.iana_timezone,
        allowed_weekdays=list(policy.allowed_weekdays),
        allowed_window_start_local=policy.allowed_window_start_local,
        allowed_window_end_local=policy.allowed_window_end_local,
        friday_cutoff_local=policy.friday_cutoff_local,
        happy_hour_blackouts=_blackouts_to_json(policy.happy_hour_blackouts),
        block_holidays=policy.block_holidays,
        block_day_before_holiday=policy.block_day_before_holiday,
        block_moratoriums=policy.block_moratoriums,
        require_payment_recheck=policy.require_payment_recheck,
        block_life_support=policy.block_life_support,
        block_critical_consumers=policy.block_critical_consumers,
        block_active_dispute=policy.block_active_dispute,
        block_active_outage=policy.block_active_outage,
        default_command_ttl_minutes=policy.default_command_ttl_minutes,
        cancel_hes_on_expiry=policy.cancel_hes_on_expiry,
        max_commands_per_hes_per_min=policy.max_commands_per_hes_per_min,
        updated_by=policy.updated_by,
        updated_at_utc=policy.updated_at_utc,
    )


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


class SqlAlchemyDisconnectPolicyRepository(DisconnectPolicyRepositoryPort):
    """PostgreSQL SQLAlchemy adapter for Disconnect Policies and Utility Calendar Events."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None:
        stmt = select(DisconnectPolicyRecord).where(
            DisconnectPolicyRecord.policy_key == policy_key.strip().lower()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else disconnect_policy_to_domain(record)

    async def save_policy(self, policy: DisconnectPolicy) -> Result[DisconnectPolicy, DomainError]:
        stmt = (
            select(DisconnectPolicyRecord)
            .where(
                or_(
                    DisconnectPolicyRecord.id == policy.id,
                    DisconnectPolicyRecord.policy_key == policy.policy_key,
                )
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing_rows = (await self._session.execute(stmt)).scalars().all()
        if len(existing_rows) > 1:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_DISCONNECT_POLICY",
                    message=f"Disconnect policy '{policy.policy_key}' conflicts with an existing row.",
                    remediation_hint="Update the existing policy without changing its policy_key.",
                )
            )
        existing = existing_rows[0] if existing_rows else None
        if existing is not None and existing.policy_key != policy.policy_key:
            return Result.fail(
                ConflictError(
                    code="DISCONNECT_POLICY_KEY_IMMUTABLE",
                    message=(
                        f"Disconnect policy '{existing.id}' already uses policy_key "
                        f"'{existing.policy_key}' and cannot be renamed to '{policy.policy_key}'."
                    ),
                    remediation_hint="Create a new DisconnectPolicy for a distinct policy_key.",
                )
            )
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = disconnect_policy_to_record(policy)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(disconnect_policy_to_domain(record))
                existing.iana_timezone = policy.iana_timezone
                existing.allowed_weekdays = list(policy.allowed_weekdays)
                existing.allowed_window_start_local = policy.allowed_window_start_local
                existing.allowed_window_end_local = policy.allowed_window_end_local
                existing.friday_cutoff_local = policy.friday_cutoff_local
                existing.happy_hour_blackouts = _blackouts_to_json(policy.happy_hour_blackouts)
                existing.block_holidays = policy.block_holidays
                existing.block_day_before_holiday = policy.block_day_before_holiday
                existing.block_moratoriums = policy.block_moratoriums
                existing.require_payment_recheck = policy.require_payment_recheck
                existing.block_life_support = policy.block_life_support
                existing.block_critical_consumers = policy.block_critical_consumers
                existing.block_active_dispute = policy.block_active_dispute
                existing.block_active_outage = policy.block_active_outage
                existing.default_command_ttl_minutes = policy.default_command_ttl_minutes
                existing.cancel_hes_on_expiry = policy.cancel_hes_on_expiry
                existing.max_commands_per_hes_per_min = policy.max_commands_per_hes_per_min
                existing.updated_by = policy.updated_by
                existing.updated_at_utc = policy.updated_at_utc
                await self._session.flush()
                return Result.ok(disconnect_policy_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_DISCONNECT_POLICY",
                    message=f"Disconnect policy '{policy.policy_key}' already exists.",
                    remediation_hint="Retry the policy update.",
                )
            )
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_DISCONNECT_POLICY_STATE",
                    message=f"Disconnect policy violated database constraints: {exc}",
                    remediation_hint="Verify policy TTL, rate limit, and key values.",
                )
            )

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
