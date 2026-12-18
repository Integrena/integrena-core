"""PostgreSQL 16 nested-SAVEPOINT narrow integration tests for DisconnectPolicyRepository."""

from __future__ import annotations

from dataclasses import replace
from datetime import date

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    CalendarEventKind,
    DisconnectPolicy,
    HappyHourBlackout,
    UtilityCalendarEvent,
)
from energy.entities.repositories import SqlAlchemyDisconnectPolicyRepository
from policies import Policy, SqlAlchemyPolicyRepository

pytestmark = pytest.mark.narrow_integration


@pytest.mark.asyncio
async def test_disconnect_policy_round_trip_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyDisconnectPolicyRepository(db_session)
    hh = HappyHourBlackout.create(
        start_local="13:00",
        end_local="14:00",
        label="Midday Peak",
    ).unwrap()
    policy = DisconnectPolicy.create(
        policy_key="test_policy_rcd",
        iana_timezone="Asia/Kolkata",
        happy_hour_blackouts=(hh,),
        updated_by="admin@utility.local",
    ).unwrap()
    saved = (await repo.save_policy(policy)).unwrap()
    loaded = await repo.get_policy("test_policy_rcd")
    assert loaded is not None
    assert loaded.id == saved.id
    assert len(loaded.happy_hour_blackouts) == 1
    assert loaded.happy_hour_blackouts[0].label == "Midday Peak"


@pytest.mark.asyncio
async def test_disconnect_calendar_events_round_trip_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyDisconnectPolicyRepository(db_session)
    holiday = UtilityCalendarEvent.create(
        event_date=date(2026, 10, 2),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="Gandhi Jayanti",
    ).unwrap()
    saved_ev = (await repo.save_calendar_event(holiday)).unwrap()
    events = await repo.list_calendar_events(
        start_date=date(2026, 10, 1),
        end_date=date(2026, 10, 31),
    )
    assert any(e.id == saved_ev.id for e in events)
    assert (await repo.delete_calendar_event(saved_ev.id)).unwrap() is True


@pytest.mark.asyncio
async def test_disconnect_policy_repo_lookups_pg(
    db_session: AsyncSession,
) -> None:
    pol_repo = SqlAlchemyDisconnectPolicyRepository(db_session)

    pol = DisconnectPolicy.create(
        policy_key="policy_pg_update",
        iana_timezone="UTC",
        updated_by="admin@utility.local",
    ).unwrap()
    saved_pol = (await pol_repo.save_policy(pol)).unwrap()
    # Update existing policy by id
    updated_pol = (
        await pol_repo.save_policy(replace(saved_pol, default_command_ttl_minutes=480))
    ).unwrap()
    assert updated_pol.default_command_ttl_minutes == 480
    # Immutable policy_key on existing id blocked
    rename_err = await pol_repo.save_policy(replace(saved_pol, policy_key="renamed_key"))
    assert rename_err.is_err and rename_err.unwrap_err().code == "DISCONNECT_POLICY_KEY_IMMUTABLE"
    assert (await pol_repo.delete_calendar_event("ig_cal_missing")).unwrap() is False

    # Updating a non-disconnect policy through DisconnectPolicyRepository fails closed
    generic_repo = SqlAlchemyPolicyRepository(db_session)
    other_pol = Policy.create(
        policy_key="other_domain_policy",
        name="Other Policy",
        policy_type="billing.late_fee",
        config_json={"grace_days": 5},
        updated_by="admin@utility.local",
    ).unwrap()
    saved_other = (await generic_repo.save(other_pol)).unwrap()
    wrong_type_err = await pol_repo.save_policy(
        replace(saved_pol, id=saved_other.id, policy_key=saved_other.policy_key)
    )
    assert wrong_type_err.is_err and wrong_type_err.unwrap_err().code == "POLICY_TYPE_MISMATCH"
