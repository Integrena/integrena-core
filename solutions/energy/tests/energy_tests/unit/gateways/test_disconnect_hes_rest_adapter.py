"""SRP unit tests for RestHesDeviceCommandAdapter disconnect dispatch and cancellation."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from connections import ConnectionProtocol
from energy.entities.models import (
    CommandTransport,
    ConnectionCategory,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)
from energy.workflows.gateways.enterprise import RestHesDeviceCommandAdapter
from http_client import HttpResponseSnapshot
from seedwork import Result

from ._disconnect_test_fakes import (
    FakeHttpClient,
    StubDeliveryExecutor,
    make_cmd,
    make_conn,
)


@pytest.mark.unit
async def test_rest_hes_adapter_returns_sync_terminal_on_http_200() -> None:
    conn = make_conn(
        conn_id="ig_con_hes_rest",
        slug="landis-gyr-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="landis_gyr",
        endpoint_url="https://hes.example.com/api",
    )
    http = FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=json.dumps(
                        {"ackId": "hes-cmd-1", "status": "SUCCEEDED", "detail": "Relay opened"}
                    ).encode(),
                    url="https://hes.example.com/api/commands",
                    attempts=1,
                )
            )
        ]
    )
    executor = StubDeliveryExecutor()
    adapter = RestHesDeviceCommandAdapter(http_client=http, delivery_executor=executor)
    cmd = make_cmd("ig_cmb_1")

    res = await adapter.dispatch_to_connection(
        connection=conn,
        batch_id="ig_cmb_1",
        command=cmd,
        hes_vendor="landis_gyr",
        hes_device_id="DEV-100",
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-1",
        expires_at_utc=cmd.expires_at_utc,
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.dispatch_mode is HesDispatchMode.SYNC_TERMINAL
    assert out.terminal_status is DeviceCommandStatus.SUCCEEDED
    assert out.outcome_reason_code is DisconnectReasonCode.HES_DISCONNECTED
    assert out.hes_command_id == "hes-cmd-1"
    assert out.delivery_ledger_id == "ig_dlv_000001"
    assert http.calls[0][1] == "https://hes.example.com/api/commands"


@pytest.mark.unit
async def test_rest_hes_adapter_returns_async_accepted_on_http_202() -> None:
    conn = make_conn(
        conn_id="ig_con_hes_async",
        slug="itron-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="itron",
        endpoint_url="https://hes.example.com/commands",
    )
    http = FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=202,
                    headers={},
                    body_bytes=b'{"ackId":"itron-job-99"}',
                    url="https://hes.example.com/commands",
                    attempts=1,
                )
            )
        ]
    )
    adapter = RestHesDeviceCommandAdapter(
        http_client=http, delivery_executor=StubDeliveryExecutor()
    )
    cmd = make_cmd("ig_cmb_2")

    res = await adapter.dispatch_to_connection(
        connection=conn,
        batch_id="ig_cmb_2",
        command=cmd,
        hes_vendor="itron",
        hes_device_id="DEV-200",
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-2",
        expires_at_utc=cmd.expires_at_utc,
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.dispatch_mode is HesDispatchMode.ASYNC_ACCEPTED
    assert out.terminal_status is None
    assert out.hes_command_id == "itron-job-99"


@pytest.mark.unit
async def test_rest_hes_adapter_maps_sync_relay_fault_failure() -> None:
    conn = make_conn(
        conn_id="ig_con_hes_fault",
        slug="lg-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="landis_gyr",
        endpoint_url="https://hes.example.com",
    )
    http = FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=json.dumps(
                        {
                            "ackId": "hes-fault-1",
                            "status": "FAILED",
                            "reason_code": "RELAY_STUCK",
                            "detail": "Contactor jammed",
                        }
                    ).encode(),
                    url="https://hes.example.com/commands",
                    attempts=1,
                )
            )
        ]
    )
    adapter = RestHesDeviceCommandAdapter(
        http_client=http, delivery_executor=StubDeliveryExecutor()
    )
    cmd = make_cmd("ig_cmb_3")

    res = await adapter.dispatch_to_connection(
        connection=conn,
        batch_id="ig_cmb_3",
        command=cmd,
        hes_vendor="landis_gyr",
        hes_device_id="DEV-300",
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-3",
        expires_at_utc=cmd.expires_at_utc,
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.dispatch_mode is HesDispatchMode.SYNC_TERMINAL
    assert out.terminal_status is DeviceCommandStatus.FAILED
    assert out.outcome_reason_code is DisconnectReasonCode.FAILED_RELAY_FAULT


@pytest.mark.unit
async def test_rest_hes_adapter_cancels_command_on_connection() -> None:
    conn = make_conn(
        conn_id="ig_con_hes_cancel",
        slug="lg-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="landis_gyr",
        endpoint_url="https://hes.example.com",
    )
    http = FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=b'{"ackId":"cancel-1"}',
                    url="https://hes.example.com/commands/hes-cmd-77/cancel",
                    attempts=1,
                )
            )
        ]
    )
    adapter = RestHesDeviceCommandAdapter(
        http_client=http, delivery_executor=StubDeliveryExecutor()
    )
    base_cmd = make_cmd("ig_cmb_4")
    dispatched = base_cmd.mark_dispatched_async(
        hes_vendor="landis_gyr",
        hes_connection_id=conn.id,
        hes_transport=CommandTransport.REST,
        hes_device_id="DEV-400",
        hes_command_id="hes-cmd-77",
        hes_delivery_ledger_id="ig_dlv_1",
        dispatched_at_utc=datetime(2026, 6, 15, 10, 5, tzinfo=UTC),
    ).unwrap()

    res = await adapter.cancel_on_connection(
        connection=conn,
        batch_id="ig_cmb_4",
        command=dispatched,
        reason="TTL expired",
        correlation_id="cor-4",
    )
    assert res.is_ok
    assert res.unwrap().cancelled is True
    assert http.calls[0][1].endswith("/commands/hes-cmd-77/cancel")


@pytest.mark.unit
async def test_rest_hes_adapter_preserves_no_relay_failure_on_idempotent_replay() -> None:
    conn = make_conn(
        conn_id="ig_con_hes_norelay",
        slug="itron-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="itron",
        endpoint_url="https://hes.example.com",
    )
    http = FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=json.dumps(
                        {
                            "hes_command_id": "itron-nr-1",
                            "status": "FAILED",
                            "reason_code": "NO_RELAY",
                            "detail": "No physical disconnect relay",
                        }
                    ).encode(),
                    url="https://hes.example.com/commands",
                    attempts=1,
                )
            )
        ]
    )
    executor = StubDeliveryExecutor()
    adapter = RestHesDeviceCommandAdapter(http_client=http, delivery_executor=executor)
    cmd = make_cmd("ig_cmb_nr")

    first = (
        await adapter.dispatch_to_connection(
            connection=conn,
            batch_id="ig_cmb_nr",
            command=cmd,
            hes_vendor="itron",
            hes_device_id="DEV-NR",
            command_type=DeviceCommandType.REMOTE_DISCONNECT,
            correlation_id="cor-nr",
            expires_at_utc=cmd.expires_at_utc,
        )
    ).unwrap()
    assert first.hes_command_id == "itron-nr-1"
    assert first.terminal_status is DeviceCommandStatus.FAILED
    assert first.outcome_reason_code is DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY

    replay = (
        await adapter.dispatch_to_connection(
            connection=conn,
            batch_id="ig_cmb_nr",
            command=cmd,
            hes_vendor="itron",
            hes_device_id="DEV-NR",
            command_type=DeviceCommandType.REMOTE_DISCONNECT,
            correlation_id="cor-nr",
            expires_at_utc=cmd.expires_at_utc,
        )
    ).unwrap()
    assert replay.was_idempotent_replay is True
    assert replay.terminal_status is DeviceCommandStatus.FAILED
    assert replay.outcome_reason_code is DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY
