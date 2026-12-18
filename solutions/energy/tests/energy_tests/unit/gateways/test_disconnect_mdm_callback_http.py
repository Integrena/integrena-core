"""SRP unit tests for MdmCommandCallbackAdapter HTTP webhook delivery and origin guards."""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from connections import ConnectionAuthType, ConnectionProtocol, ConnectionSpec
from energy.entities.models import ConnectionCategory
from energy.workflows.gateways.enterprise import MdmCommandCallbackAdapter
from http_client import HttpResponseSnapshot
from seedwork import NotFoundError, Result

from ._disconnect_test_fakes import (
    FakeConnectionRepo,
    FakeHttpClient,
    StubDeliveryExecutor,
    make_batch,
    make_cmd,
    make_conn,
)


@pytest.mark.unit
async def test_mdm_callback_adapter_delivers_webhook_payload() -> None:
    http = FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=b'{"ackId":"mdm-cb-1"}',
                    url="https://mdm.example.com/callbacks",
                    attempts=1,
                )
            )
        ]
    )
    mdm_conn = make_conn(
        conn_id="ig_con_mdm_cb",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.REST,
        vendor="oracle_mdm",
        endpoint_url="https://mdm.example.com",
    )
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((mdm_conn,)),
        http_client=http,
        delivery_executor=StubDeliveryExecutor(),
    )
    batch = make_batch()
    cmd = make_cmd(batch.id)
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(cmd,),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-final:1",
        correlation_id="cor-cb-1",
    )
    assert res.is_ok
    assert res.unwrap().external_ack_id == "mdm-cb-1"
    sent_payload = json.loads(http.calls[0][3].decode())
    assert sent_payload["event_kind"] == "AGGREGATED_FINAL"
    assert sent_payload["cancelled_count"] == 0
    assert len(sent_payload["commands"]) == 1


@pytest.mark.unit
async def test_mdm_callback_adapter_blocks_untrusted_callback_origin() -> None:
    mdm_conn = make_conn(
        conn_id="ig_con_mdm_cb2",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.REST,
        vendor="oracle_mdm",
        endpoint_url="https://trusted-mdm.example.com",
    )
    http = FakeHttpClient([])
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((mdm_conn,)),
        http_client=http,
        delivery_executor=StubDeliveryExecutor(),
    )
    batch = make_batch()
    cmd = make_cmd(batch.id)
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(cmd,),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-evil:1",
        correlation_id="cor-cb-evil",
    )
    assert res.is_err
    assert res.unwrap_err().code == "MDM_CALLBACK_ORIGIN_MISMATCH"
    assert http.calls == []


@pytest.mark.unit
async def test_mdm_callback_adapter_blocks_non_mdm_connection_credential_theft() -> None:
    sap_conn = ConnectionSpec.create(
        slug="sap-isu",
        name="SAP IS-U",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap-isu.internal",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref="sap_secret",
    ).unwrap()
    mdm_conn = ConnectionSpec.create(
        slug="oracle_mdm",
        name="Oracle MDM",
        category=ConnectionCategory.MDM,
        vendor="oracle_mdm",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://mdm.example.com",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    http = FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    body_bytes=b'{"ackId":"a"}',
                    headers={},
                    url="https://sap-isu.internal/admin",
                    attempts=1,
                )
            )
        ]
    )
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((sap_conn, mdm_conn)),
        http_client=http,
        delivery_executor=StubDeliveryExecutor(),
    )
    batch = replace(
        make_batch(callback_target="https://sap-isu.internal/admin"),
        source_system="sap-isu",
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(make_cmd(batch.id),),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="confused-deputy:1",
        correlation_id="cor-cd",
    )
    assert res.is_err
    assert res.unwrap_err().code == "MDM_CALLBACK_ORIGIN_MISMATCH"
    assert http.calls == []


@pytest.mark.unit
async def test_mdm_callback_adapter_rejects_malformed_origin_urls() -> None:
    mdm_conn = ConnectionSpec.create(
        slug="oracle_mdm",
        name="Oracle MDM",
        category=ConnectionCategory.MDM,
        vendor="oracle_mdm",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://mdm.example.com",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((mdm_conn,)),
        http_client=FakeHttpClient([]),
        delivery_executor=StubDeliveryExecutor(),
    )
    for bad_url in (
        "https://mdm.example.com:99999/cb",
        "https://user:pass@mdm.example.com/cb",
    ):
        batch = make_batch(callback_target=bad_url)
        res = await adapter.deliver_command_callback(
            batch=batch,
            commands=(),
            event_kind="AGGREGATED_FINAL",
            idempotency_key=f"bad-url:{bad_url}",
            correlation_id="cor-bad",
        )
        assert res.is_err
        assert res.unwrap_err().code == "INVALID_MDM_CALLBACK_URL"


@pytest.mark.unit
async def test_mdm_callback_adapter_returns_not_found_without_target() -> None:
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo(()),
        http_client=FakeHttpClient([]),
        delivery_executor=StubDeliveryExecutor(),
    )
    batch = make_batch(callback_target=None)
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-missing",
        correlation_id="cor-miss",
    )
    assert res.is_err
    assert isinstance(res.unwrap_err(), NotFoundError)
