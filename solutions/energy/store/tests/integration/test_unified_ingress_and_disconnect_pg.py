"""PostgreSQL 16 nested-SAVEPOINT narrow integration tests for Unified Ingress & Disconnect repos."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    SqlAlchemyConnectionRepository,
)
from energy_canonical import (
    CalendarEventKind,
    CommandResponseMode,
    CommandTransport,
    ConnectionCategory,
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectPolicy,
    DisconnectReasonCode,
    HappyHourBlackout,
    MeterAsset,
    ServicePoint,
    UtilityCalendarEvent,
)
from energy_store import (
    SqlAlchemyConsumerRepository,
    SqlAlchemyDeviceCommandRepository,
    SqlAlchemyDisconnectPolicyRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyServicePointRepository,
)
from policies import Policy, SqlAlchemyPolicyRepository
from webhooks import (
    PayloadSemantic,
    SqlAlchemyWebhookEndpointRepository,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)

pytestmark = pytest.mark.narrow_integration


@pytest.mark.asyncio
async def test_webhook_endpoint_and_routes_round_trip_with_kafka_connection(
    db_session: AsyncSession,
) -> None:
    conn_repo = SqlAlchemyConnectionRepository(db_session)
    wh_repo = SqlAlchemyWebhookEndpointRepository(db_session)

    kafka_conn = ConnectionSpec.create(
        slug="test-kafka-mdm",
        name="Test Kafka MDM Broker",
        category=ConnectionCategory.MESSAGING,
        vendor="kafka",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="redpanda:9092",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    saved_conn = (await conn_repo.save_connection(kafka_conn)).unwrap()
    assert saved_conn.protocol is ConnectionProtocol.KAFKA

    endpoint = WebhookEndpoint.create(
        endpoint_slug="test-oracle-mdm",
        name="Test Oracle MDM Ingress",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="test_mdm_secret_v1",
        bound_connection_id=saved_conn.id,
    ).unwrap()
    saved_ep = (await wh_repo.save_endpoint(endpoint)).unwrap()

    cmd_route = WebhookEventRoute.create(
        endpoint_id=saved_ep.id,
        event_pattern="meter.remote_disconnect",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="energy.RemoteDisconnectBatchWorkflow",
        priority=10,
    ).unwrap()
    (await wh_repo.save_route(cmd_route)).unwrap()

    loaded = await wh_repo.get_by_slug("test-oracle-mdm")
    assert loaded is not None
    assert loaded.bound_connection_id == saved_conn.id
    assert len(loaded.event_routes) == 1
    assert loaded.match_route("meter.remote_disconnect") is not None

    rotated = loaded.rotate_secret("test_mdm_secret_v2").unwrap()
    saved_rot = (await wh_repo.save_endpoint(rotated)).unwrap()
    assert saved_rot.primary_secret_ref == "test_mdm_secret_v2"
    assert saved_rot.secondary_secret_ref == "test_mdm_secret_v1"

    assert (
        await wh_repo.delete_route(endpoint_id=saved_ep.id, route_id=cmd_route.id)
    ).unwrap() is True
    assert (await wh_repo.delete_endpoint(saved_ep.id)).unwrap() is True


@pytest.mark.asyncio
async def test_disconnect_policy_and_calendar_events_round_trip(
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
async def test_device_command_batch_and_commands_lifecycle_and_safety_columns(
    db_session: AsyncSession,
) -> None:
    cmd_repo = SqlAlchemyDeviceCommandRepository(db_session)
    consumer_repo = SqlAlchemyConsumerRepository(db_session)
    meter_repo = SqlAlchemyMeterAssetRepository(db_session)

    now = datetime.now(UTC)
    consumer = Consumer.create(
        account_number="ACC-LIFE-PG-1",
        full_name="Protected Medical Account",
        is_life_support=True,
        is_critical_infrastructure=False,
    ).unwrap()
    saved_c = (await consumer_repo.upsert(consumer)).unwrap()
    assert saved_c.is_life_support is True

    meter = MeterAsset.create(
        meter_serial="MTR-NORELAY-PG-1",
        iana_timezone="Asia/Kolkata",
        effective_from_utc=now - timedelta(days=1),
        has_disconnect_relay=False,
    ).unwrap()
    saved_m = (await meter_repo.upsert_scd2(meter)).unwrap()
    assert saved_m.has_disconnect_relay is False

    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-BATCH-PG-001",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=4),
        total_count=1,
        temporal_workflow_id="disconnect:test_pg_1",
    ).unwrap()
    saved_batch = (await cmd_repo.save_batch(batch)).unwrap()

    cmd = DeviceCommand.create(
        batch_id=saved_batch.id,
        external_command_id="CMD-EXT-01",
        meter_serial="MTR-NORELAY-PG-1",
        account_number="ACC-LIFE-PG-1",
        expires_at_utc=now + timedelta(hours=4),
    ).unwrap()
    dispatched = cmd.mark_dispatched_async(
        hes_vendor="landis_gyr",
        hes_connection_id=None,
        hes_transport=CommandTransport.REST,
        hes_device_id="DEV-01",
        hes_command_id="LG-ASYNC-999",
        hes_delivery_ledger_id=None,
        dispatched_at_utc=now,
    ).unwrap()
    (await cmd_repo.save_commands((dispatched,))).unwrap()

    by_hes = await cmd_repo.get_command_by_hes_command_id(
        hes_vendor="landis_gyr",
        hes_command_id="LG-ASYNC-999",
    )
    assert by_hes is not None and by_hes.id == cmd.id
    active = await cmd_repo.list_active_commands_by_account("ACC-LIFE-PG-1")
    assert len(active) == 1

    completed = dispatched.mark_terminal(
        status=DeviceCommandStatus.SUCCEEDED,
        reason_code=DisconnectReasonCode.HES_DISCONNECTED,
        detail="Relay opened successfully.",
        completed_at_utc=now + timedelta(seconds=5),
    ).unwrap()
    (await cmd_repo.save_commands((completed,))).unwrap()
    assert await cmd_repo.list_active_commands_by_account("ACC-LIFE-PG-1") == ()

    # Verify batch queries, terminal immutability, total_count immutability, and batch_id guard
    assert await cmd_repo.get_batch_by_id(saved_batch.id) is not None
    assert (
        await cmd_repo.get_batch_by_external_id(
            source_system="oracle_mdm", external_batch_id="MDM-BATCH-PG-001"
        )
        is not None
    )
    by_ids = await cmd_repo.get_batches_by_ids((saved_batch.id,))
    assert any(b.id == saved_batch.id for b in by_ids)
    listed_cmds = await cmd_repo.list_commands_by_batch(saved_batch.id)
    assert len(listed_cmds) == 1

    # Terminal command overwrite blocked
    reopened = replace(completed, status=DeviceCommandStatus.FAILED)
    err_term = await cmd_repo.save_commands((reopened,))
    assert err_term.is_err and err_term.unwrap_err().code == "COMMAND_ALREADY_TERMINAL"

    # Cross-batch command overwrite blocked
    wrong_batch = replace(completed, batch_id="ig_dcb_other_batch")
    err_batch = await cmd_repo.save_commands((wrong_batch,))
    assert err_batch.is_err and err_batch.unwrap_err().code == "COMMAND_BATCH_MISMATCH"

    # Immutable total_count blocked
    mutated_total = replace(saved_batch, total_count=99)
    err_total = await cmd_repo.save_batch(mutated_total)
    assert err_total.is_err and err_total.unwrap_err().code == "COMMAND_BATCH_TOTAL_IMMUTABLE"

    # Terminal batch immutability enforced
    terminal_batch = saved_batch.transition(
        status=DeviceCommandBatchStatus.COMPLETED,
        succeeded_count=1,
        completed_at_utc=now + timedelta(seconds=10),
    ).unwrap()
    (await cmd_repo.save_batch(terminal_batch)).unwrap()
    err_term_batch = await cmd_repo.save_batch(
        replace(terminal_batch, status=DeviceCommandBatchStatus.EXPIRED)
    )
    assert (
        err_term_batch.is_err
        and err_term_batch.unwrap_err().code == "COMMAND_BATCH_ALREADY_TERMINAL"
    )


@pytest.mark.asyncio
async def test_webhook_and_policy_repo_conflicts_and_lookups_pg(
    db_session: AsyncSession,
) -> None:
    wh_repo = SqlAlchemyWebhookEndpointRepository(db_session)
    pol_repo = SqlAlchemyDisconnectPolicyRepository(db_session)

    ep1 = WebhookEndpoint.create(
        endpoint_slug="ep-guard-1",
        name="Endpoint Guard 1",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_g1",
    ).unwrap()
    ep2 = WebhookEndpoint.create(
        endpoint_slug="ep-guard-2",
        name="Endpoint Guard 2",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_g2",
    ).unwrap()
    (await wh_repo.save_endpoint(ep1)).unwrap()
    (await wh_repo.save_endpoint(ep2)).unwrap()
    assert await wh_repo.get_by_id(ep1.id) is not None
    assert len(await wh_repo.list_endpoints()) >= 2

    route = WebhookEventRoute.create(
        endpoint_id=ep1.id,
        event_pattern="meter.updated",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_g1",
        priority=10,
    ).unwrap()
    (await wh_repo.save_route(route)).unwrap()
    # Update same route cleanly
    (await wh_repo.save_route(replace(route, priority=25))).unwrap()
    # Cross-endpoint route overwrite blocked
    hijack = await wh_repo.save_route(replace(route, endpoint_id=ep2.id))
    assert hijack.is_err and hijack.unwrap_err().code == "WEBHOOK_ROUTE_ENDPOINT_MISMATCH"
    # Deleting non-existent route/endpoint returns False
    assert (await wh_repo.delete_route(endpoint_id=ep2.id, route_id=route.id)).unwrap() is False
    assert (await wh_repo.delete_endpoint("ig_whk_does_not_exist")).unwrap() is False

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


@pytest.mark.asyncio
async def test_device_command_bulk_queries_pg(db_session: AsyncSession) -> None:
    cmd_repo = SqlAlchemyDeviceCommandRepository(db_session)
    consumer_repo = SqlAlchemyConsumerRepository(db_session)
    sp_repo = SqlAlchemyServicePointRepository(db_session)

    now = datetime.now(UTC)
    c1 = Consumer.create(account_number="ACC-BULK-1", full_name="Alice").unwrap()
    c2 = Consumer.create(account_number="ACC-BULK-2", full_name="Bob").unwrap()
    (await consumer_repo.upsert(c1)).unwrap()
    (await consumer_repo.upsert(c2)).unwrap()
    found_consumers = await consumer_repo.get_by_account_numbers(
        ("ACC-BULK-1", "ACC-BULK-2", "ACC-NONE")
    )
    assert set(found_consumers.keys()) == {"ACC-BULK-1", "ACC-BULK-2"}
    assert await consumer_repo.get_by_account_numbers(()) == {}

    sp1 = ServicePoint.create(
        service_point_code="SP-BULK-1",
        premise_code="PRM-BULK-1",
    ).unwrap()
    (await sp_repo.upsert(sp1)).unwrap()
    found_sps = await sp_repo.get_by_codes(("SP-BULK-1", "SP-NONE"))
    assert set(found_sps.keys()) == {"SP-BULK-1"}
    assert await sp_repo.get_by_codes(()) == {}

    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-BULK-PG-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.KAFKA,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.KAFKA,
        expires_at_utc=now + timedelta(hours=3),
        total_count=3,
        policy_key="commercial_disconnect",
        temporal_workflow_id="cmd-remote_disconnect_commands-MDM-BULK-PG-1",
        now_utc=now,
    ).unwrap()
    cmd1 = replace(
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-B-1",
            meter_serial="MTR-B-1",
            account_number="ACC-BULK-1",
            expires_at_utc=now + timedelta(hours=3),
        ).unwrap(),
        hes_vendor="landis_gyr",
    )
    cmd2 = replace(
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-B-2",
            meter_serial="MTR-B-2",
            account_number="ACC-BULK-2",
            expires_at_utc=now + timedelta(hours=3),
        ).unwrap(),
        hes_vendor="landis_gyr",
    )
    cmd3 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-B-3",
            meter_serial="MTR-B-3",
            account_number="ACC-BULK-3",
            expires_at_utc=now + timedelta(hours=3),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.CANCELLED,
            reason_code=DisconnectReasonCode.CANCELLED_BY_OPERATOR,
            detail="Cancelled by operator",
            completed_at_utc=now,
        )
        .unwrap()
    )

    saved_batch, saved_cmds = (
        await cmd_repo.create_batch_with_commands(batch, (cmd1, cmd2, cmd3))
    ).unwrap()
    assert saved_batch.policy_key == "commercial_disconnect"
    assert len(saved_cmds) == 3

    by_wf = await cmd_repo.get_batch_by_workflow_id("cmd-remote_disconnect_commands-MDM-BULK-PG-1")
    assert by_wf is not None and by_wf.id == batch.id

    fetched_ids = await cmd_repo.get_commands_by_ids((cmd1.id, cmd3.id))
    assert {c.id for c in fetched_ids} == {cmd1.id, cmd3.id}
    assert await cmd_repo.get_commands_by_ids(()) == ()

    by_status = await cmd_repo.list_commands_by_batch_and_status(
        batch.id, (DeviceCommandStatus.CANCELLED,)
    )
    assert [c.id for c in by_status] == [cmd3.id]
    assert await cmd_repo.list_commands_by_batch_and_status(batch.id, ()) == ()

    pending_hes = await cmd_repo.list_pending_commands_for_hes(
        batch.id, hes_vendor="landis_gyr", hes_connection_id=None, limit=10
    )
    assert {c.id for c in pending_hes} == {cmd1.id, cmd2.id}

    by_accts = await cmd_repo.list_commands_by_batch_and_accounts(
        batch.id, ("ACC-BULK-1", "ACC-BULK-3")
    )
    assert [c.id for c in by_accts] == [cmd1.id]
    assert await cmd_repo.list_commands_by_batch_and_accounts(batch.id, ()) == ()

    counts = await cmd_repo.count_commands_by_status(batch.id)
    assert counts[DeviceCommandStatus.PENDING] == 2
    assert counts[DeviceCommandStatus.CANCELLED] == 1

    cancelled_batch = saved_batch.transition(
        status=DeviceCommandBatchStatus.CANCELLED,
        cancelled_count=3,
        completed_at_utc=now + timedelta(seconds=10),
    ).unwrap()
    persisted_cancelled = (await cmd_repo.save_batch(cancelled_batch)).unwrap()
    assert persisted_cancelled.cancelled_count == 3
