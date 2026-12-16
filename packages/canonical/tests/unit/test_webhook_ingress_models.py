"""Pure unit tests (zero mocks) for Unified Webhook Ingress & Protocol-Aware Endpoints."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

from canonical import (
    CalendarEventKind,
    CommandResponseMode,
    CommandTransport,
    ConnectionProtocol,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectPolicy,
    DisconnectReasonCode,
    HappyHourBlackout,
    PayloadSemantic,
    UtilityCalendarEvent,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
    resolve_event_discriminator,
    validate_connection_endpoint_format,
)


def test_resolve_event_discriminator_follows_three_tier_precedence() -> None:
    assert (
        resolve_event_discriminator(
            headers={"X-Event-Type": "meter.remote_disconnect"},
            parsed_body={"event_type": "ignored.body"},
            query_params={"event": "ignored.query"},
        )
        == "meter.remote_disconnect"
    )
    assert (
        resolve_event_discriminator(
            headers={},
            parsed_body={"action": "hes.command.result"},
            query_params={"event": "ignored.query"},
        )
        == "hes.command.result"
    )
    assert (
        resolve_event_discriminator(
            headers={},
            parsed_body={},
            query_params={"event": "consumer.updated"},
        )
        == "consumer.updated"
    )
    assert resolve_event_discriminator(headers={}, parsed_body=None, query_params={}) is None


def test_webhook_endpoint_matches_explicit_route_over_wildcard_and_rotates_secret() -> None:
    endpoint = WebhookEndpoint.create(
        endpoint_slug="oracle-mdm",
        name="Oracle MDM Ingress",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="oracle_mdm_secret_v1",
        bound_connection_id="ig_con_mdm",
    ).unwrap()
    assert endpoint.ingress_path == "/api/v1/ingress/oracle-mdm"

    wildcard = WebhookEventRoute.create(
        endpoint_id=endpoint.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_meters",
        priority=10,
    ).unwrap()
    cmd_route = WebhookEventRoute.create(
        endpoint_id=endpoint.id,
        event_pattern="meter.remote_disconnect",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="energy.RemoteDisconnectBatchWorkflow",
        priority=10,
    ).unwrap()
    populated = replace(endpoint, event_routes=(wildcard, cmd_route))

    matched_cmd = populated.match_route("meter.remote_disconnect")
    matched_fallback = populated.match_route("meter.updated")
    assert matched_cmd is not None and matched_cmd.id == cmd_route.id
    assert matched_fallback is not None and matched_fallback.id == wildcard.id

    rotated = populated.rotate_secret("oracle_mdm_secret_v2").unwrap()
    assert rotated.primary_secret_ref == "oracle_mdm_secret_v2"
    assert rotated.secondary_secret_ref == "oracle_mdm_secret_v1"
    assert rotated.secret_rotated_at_utc is not None


def test_webhook_event_route_enforces_data_vs_command_dispatch_invariants() -> None:
    bad_data = WebhookEventRoute.create(
        endpoint_id="ig_whk_1",
        event_pattern="consumer.updated",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="energy.RemoteDisconnectBatchWorkflow",
    )
    bad_cmd = WebhookEventRoute.create(
        endpoint_id="ig_whk_1",
        event_pattern="meter.remote_disconnect",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
    )
    bad_signal = WebhookEventRoute.create(
        endpoint_id="ig_whk_1",
        event_pattern="hes.command.result",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
        target_ref="hes_command_result",
        correlation_key_path=None,
    )
    assert bad_data.is_err and bad_data.unwrap_err().code == "INVALID_DATA_ROUTE_DISPATCH"
    assert bad_cmd.is_err and bad_cmd.unwrap_err().code == "INVALID_COMMAND_ROUTE_DISPATCH"
    assert bad_signal.is_err and bad_signal.unwrap_err().code == "INVALID_CORRELATION_KEY_PATH"


def test_validate_connection_endpoint_format_supports_kafka_sftp_and_http() -> None:
    assert validate_connection_endpoint_format(
        ConnectionProtocol.KAFKA, "redpanda:9092,redpanda-2:9092"
    ).is_ok
    assert validate_connection_endpoint_format(
        ConnectionProtocol.KAFKA, "https://redpanda:9092"
    ).is_err
    assert validate_connection_endpoint_format(
        ConnectionProtocol.SFTP, "sftp://files.utility.internal:22/drops"
    ).is_ok
    assert validate_connection_endpoint_format(
        ConnectionProtocol.SFTP, "sftp://files.utility.internal:22/../etc"
    ).is_err
    assert validate_connection_endpoint_format(
        ConnectionProtocol.REST, "https://api.utility.internal"
    ).is_ok
    assert validate_connection_endpoint_format(ConnectionProtocol.REST, "redpanda:9092").is_err
    # P0-2 / P2 endpoint format edge cases
    assert validate_connection_endpoint_format(
        ConnectionProtocol.SFTP, "sftp://files.utility.internal:99999/drops"
    ).is_err
    assert validate_connection_endpoint_format(
        ConnectionProtocol.KAFKA, "redpanda:9092,,redpanda-2:9092"
    ).is_err
    assert validate_connection_endpoint_format(ConnectionProtocol.REST, "https://").is_err


def test_webhook_endpoint_enforces_mtls_subject_wildcard_priority_and_rotation_guards() -> None:
    missing_mtls = WebhookEndpoint.create(
        endpoint_slug="mtls-partner",
        name="mTLS Partner",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
    )
    assert missing_mtls.is_err and missing_mtls.unwrap_err().code == "MISSING_MTLS_SUBJECT"

    mtls_ep = WebhookEndpoint.create(
        endpoint_slug="mtls-partner",
        name="mTLS Partner",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject="CN=mdm.utility.internal",
        bound_connection_id="ig_con_1",
    ).unwrap()
    assert mtls_ep.rotate_secret("some_secret").unwrap_err().code == "SECRET_ROTATION_NOT_SUPPORTED"

    cleared = mtls_ep.with_updates(bound_connection_id=None).unwrap()
    assert cleared.bound_connection_id is None

    # Explicit route with worse numeric priority still beats wildcard '*'
    wildcard = WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
        priority=1,
    ).unwrap()
    explicit = WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern="Meter.Remote_Disconnect",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="energy.RemoteDisconnectBatchWorkflow",
        priority=500,
    ).unwrap()
    assert explicit.event_pattern == "meter.remote_disconnect"
    populated = replace(mtls_ep, event_routes=(wildcard, explicit))
    matched = populated.match_route("METER.REMOTE_DISCONNECT")
    assert matched is not None and matched.id == explicit.id

    hmac_ep = WebhookEndpoint.create(
        endpoint_slug="hmac-partner",
        name="HMAC Partner",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_v1",
    ).unwrap()
    assert hmac_ep.rotate_secret("sec_v1").unwrap_err().code == "UNCHANGED_SECRET_REF"


def test_validate_connection_endpoint_rejects_embedded_credentials() -> None:
    res_http = validate_connection_endpoint_format(
        ConnectionProtocol.REST, "https://admin:secret@sap.utility.internal/api"
    )
    assert res_http.is_err and res_http.unwrap_err().code == "EMBEDDED_URL_CREDENTIALS"
    res_sftp = validate_connection_endpoint_format(
        ConnectionProtocol.SFTP, "sftp://ops:secret@files.utility.internal:22/drops"
    )
    assert res_sftp.is_err and res_sftp.unwrap_err().code == "EMBEDDED_URL_CREDENTIALS"


def test_webhook_endpoint_with_updates_clears_stale_secrets_on_strategy_switch() -> None:
    hmac_ep = WebhookEndpoint.create(
        endpoint_slug="switch-ep",
        name="Switch Endpoint",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_v1",
    ).unwrap()
    rotated = hmac_ep.rotate_secret("sec_v2").unwrap()
    assert rotated.secondary_secret_ref == "sec_v1"

    switched = rotated.with_updates(
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject="CN=partner.utility.internal",
    ).unwrap()
    assert switched.primary_secret_ref is None
    assert switched.secondary_secret_ref is None
    assert switched.secret_rotated_at_utc is None
    assert switched.allowed_mtls_subject == "CN=partner.utility.internal"


def test_inactive_webhook_endpoint_never_matches_routes() -> None:
    ep = WebhookEndpoint.create(
        endpoint_slug="disabled-ep",
        name="Disabled Endpoint",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_v1",
        is_active=False,
    ).unwrap()
    route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
    ).unwrap()
    assert replace(ep, event_routes=(route,)).match_route("consumer.updated") is None


def test_disconnect_policy_and_calendar_validation_invariants() -> None:
    assert HappyHourBlackout.create(start_local="25:00", end_local="18:00", label="Bad").is_err
    assert HappyHourBlackout.create(start_local="18:00", end_local="18:00", label="Equal").is_err
    assert HappyHourBlackout.create(start_local="13:00", end_local="14:00", label="   ").is_err

    assert DisconnectPolicy.create(policy_key="   ", iana_timezone="UTC").is_err
    assert DisconnectPolicy.create(policy_key="p1", iana_timezone="Mars/Olympus").is_err
    assert DisconnectPolicy.create(
        policy_key="p1",
        iana_timezone="UTC",
        allowed_window_start_local="bad",
        allowed_window_end_local="17:00",
    ).is_err
    assert DisconnectPolicy.create(
        policy_key="p1",
        iana_timezone="UTC",
        allowed_window_start_local="17:00",
        allowed_window_end_local="09:00",
    ).is_err
    assert DisconnectPolicy.create(policy_key="p1", iana_timezone="UTC", allowed_weekdays=()).is_err
    assert DisconnectPolicy.create(
        policy_key="p1", iana_timezone="UTC", allowed_weekdays=(9,)
    ).is_err
    assert DisconnectPolicy.create(
        policy_key="p1", iana_timezone="UTC", default_command_ttl_minutes=0
    ).is_err
    assert DisconnectPolicy.create(
        policy_key="p1", iana_timezone="UTC", max_commands_per_hes_per_min=0
    ).is_err
    assert DisconnectPolicy.create(
        policy_key="p1", iana_timezone="UTC", friday_cutoff_local="25:99"
    ).is_err

    assert UtilityCalendarEvent.create(
        event_date=date(2026, 10, 2),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="   ",
    ).is_err


def test_device_command_batch_and_command_state_machine_invariants() -> None:
    now = datetime(2026, 12, 15, 10, 0, 0, tzinfo=UTC)
    naive = datetime(2026, 12, 15, 10, 0, 0)

    assert DeviceCommandBatch.create(
        external_batch_id=" ",
        source_system="mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=1),
        total_count=1,
        temporal_workflow_id="wf-1",
        now_utc=now,
    ).is_err
    assert DeviceCommandBatch.create(
        external_batch_id="B-1",
        source_system="mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now - timedelta(minutes=1),
        total_count=1,
        temporal_workflow_id="wf-1",
        now_utc=now,
    ).is_err
    assert DeviceCommandBatch.create(
        external_batch_id="B-1",
        source_system="mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=1),
        total_count=0,
        temporal_workflow_id="wf-1",
        now_utc=now,
    ).is_err

    batch = DeviceCommandBatch.create(
        external_batch_id="B-OK",
        source_system="mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=2,
        temporal_workflow_id="wf-ok",
        now_utc=now,
    ).unwrap()
    assert (
        batch.transition(status=DeviceCommandBatchStatus.PROCESSING, succeeded_count=5)
        .unwrap_err()
        .code
        == "INVALID_BATCH_COUNTS"
    )
    assert (
        batch.transition(status=DeviceCommandBatchStatus.COMPLETED, completed_at_utc=None)
        .unwrap_err()
        .code
        == "MISSING_COMPLETED_TIMESTAMP"
    )
    assert (
        batch.transition(
            status=DeviceCommandBatchStatus.COMPLETED,
            completed_at_utc=now - timedelta(seconds=1),
        )
        .unwrap_err()
        .code
        == "INVALID_TIMESTAMP_ORDER"
    )

    done_batch = batch.transition(
        status=DeviceCommandBatchStatus.COMPLETED,
        succeeded_count=2,
        completed_at_utc=now + timedelta(minutes=5),
    ).unwrap()
    assert done_batch.is_terminal is True
    assert (
        done_batch.transition(
            status=DeviceCommandBatchStatus.EXPIRED,
            completed_at_utc=now + timedelta(minutes=6),
        )
        .unwrap_err()
        .code
        == "COMMAND_BATCH_ALREADY_TERMINAL"
    )

    assert DeviceCommand.create(
        batch_id="",
        external_command_id="E1",
        meter_serial="M1",
        expires_at_utc=now + timedelta(hours=1),
    ).is_err
    assert DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="E1",
        meter_serial="M1",
        expires_at_utc=naive,
    ).is_err

    cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="E1",
        meter_serial="M1",
        expires_at_utc=now + timedelta(hours=1),
    ).unwrap()
    waiting = cmd.mark_waiting_window(
        reason_code=DisconnectReasonCode.HAPPY_HOUR_BLACKOUT,
        detail="Deferred until 14:00",
        rule_evaluation_json={"rule": "happy_hour"},
    ).unwrap()
    assert waiting.status is DeviceCommandStatus.WAITING_WINDOW

    assert (
        waiting.mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=CommandTransport.REST,
            hes_device_id="D1",
            hes_command_id="H1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=naive,
        )
        .unwrap_err()
        .code
        == "NAIVE_TIMESTAMP"
    )
    assert (
        waiting.mark_dispatched_async(
            hes_vendor="",
            hes_connection_id=None,
            hes_transport=CommandTransport.REST,
            hes_device_id="D1",
            hes_command_id="H1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap_err()
        .code
        == "INVALID_HES_DISPATCH_METADATA"
    )

    dispatched = waiting.mark_dispatched_async(
        hes_vendor="landis_gyr",
        hes_connection_id="ig_con_1",
        hes_transport=CommandTransport.REST,
        hes_device_id="D1",
        hes_command_id="H1",
        hes_delivery_ledger_id=None,
        dispatched_at_utc=now + timedelta(seconds=10),
    ).unwrap()
    assert (
        dispatched.mark_waiting_window(
            reason_code=DisconnectReasonCode.OUTSIDE_ALLOWED_WINDOW,
            detail="nope",
        )
        .unwrap_err()
        .code
        == "INVALID_COMMAND_TRANSITION"
    )
    assert (
        dispatched.mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id="ig_con_1",
            hes_transport=CommandTransport.REST,
            hes_device_id="D1",
            hes_command_id="H2",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now + timedelta(seconds=11),
        )
        .unwrap_err()
        .code
        == "COMMAND_ALREADY_DISPATCHED"
    )
    assert (
        dispatched.mark_terminal(
            status=DeviceCommandStatus.PENDING,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="bad",
            completed_at_utc=now + timedelta(seconds=20),
        )
        .unwrap_err()
        .code
        == "NON_TERMINAL_STATUS"
    )
    assert (
        dispatched.mark_terminal(
            status=DeviceCommandStatus.SUCCEEDED,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="early",
            completed_at_utc=now + timedelta(seconds=5),
        )
        .unwrap_err()
        .code
        == "INVALID_TIMESTAMP_ORDER"
    )

    done = dispatched.mark_terminal(
        status=DeviceCommandStatus.SUCCEEDED,
        reason_code=DisconnectReasonCode.HES_DISCONNECTED,
        detail="ok",
        completed_at_utc=now + timedelta(seconds=20),
    ).unwrap()
    assert (
        done.mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id="ig_con_1",
            hes_transport=CommandTransport.REST,
            hes_device_id="D1",
            hes_command_id="H3",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now + timedelta(seconds=25),
        )
        .unwrap_err()
        .code
        == "COMMAND_ALREADY_TERMINAL"
    )
    assert (
        done.mark_terminal(
            status=DeviceCommandStatus.FAILED,
            reason_code=DisconnectReasonCode.FAILED_NO_HES_BINDING,
            detail="overwrite",
            completed_at_utc=now + timedelta(seconds=30),
        )
        .unwrap_err()
        .code
        == "COMMAND_ALREADY_TERMINAL"
    )

    late = done.record_late_callback({"status": "LATE"})
    assert late.late_callback_json is not None
    assert late.status is DeviceCommandStatus.SUCCEEDED


def test_webhook_model_validation_and_update_error_paths() -> None:
    assert WebhookEndpoint.create(
        endpoint_slug="BAD SLUG!",
        name="Bad",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec",
    ).is_err
    assert WebhookEndpoint.create(
        endpoint_slug="good-slug",
        name="   ",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec",
    ).is_err
    assert WebhookEndpoint.create(
        endpoint_slug="good-slug",
        name="No Secret",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref=None,
    ).is_err
    assert WebhookEndpoint.create(
        endpoint_slug="mtls-bad",
        name="mTLS Missing Subject",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject=None,
    ).is_err
    mtls_ep = WebhookEndpoint.create(
        endpoint_slug="mtls-ok",
        name="mTLS OK",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject="CN=ok.local",
    ).unwrap()
    assert mtls_ep.rotate_secret("new_sec").unwrap_err().code == "SECRET_ROTATION_NOT_SUPPORTED"
    assert (
        mtls_ep.with_updates(
            verification_strategy=VerificationStrategy.SHARED_HEADER_SECRET,
            primary_secret_ref="api_key_v1",
        )
        .unwrap()
        .allowed_mtls_subject
        is None
    )

    assert WebhookEventRoute.create(
        endpoint_id=" ",
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
    ).is_err
    assert WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern=" ",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
    ).is_err
    assert WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="energy.RemoteDisconnectBatchWorkflow",
    ).is_err
    assert WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
        target_ref="sig",
        correlation_key_path=None,
    ).is_err
    assert WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
        priority=-5,
    ).is_err
