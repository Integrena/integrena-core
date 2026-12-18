"""Zero-mock unit tests for Kafka and SFTP transport connector clients."""

from __future__ import annotations

import hashlib

import pytest

from connections.auth import ResolvedConnectionAuth
from connections.domain import ConnectionProtocol
from connectors.contracts import WireBatchDispatchRequest, WireOperationRequest
from connectors.kafka.client import build_client as build_kafka
from connectors.runtime import ConnectorClientBuildContext
from connectors.sftp.client import build_client as build_sftp
from delivery_ledger.domain import DeliveryTransport

from ._http_fakes import StubHttpClient, fixed_clock, make_connection
from ._platform_fakes import (
    InMemorySftpTransfer,
    RecordingDeliveryExecutor,
    RecordingMessagePublisher,
)


def _transport_ctx(
    vendor: str,
    *,
    protocol: ConnectionProtocol,
    endpoint_url: str,
    publisher: RecordingMessagePublisher | None = None,
    sftp: InMemorySftpTransfer | None = None,
) -> tuple[ConnectorClientBuildContext, RecordingDeliveryExecutor]:
    delivery = RecordingDeliveryExecutor()
    return (
        ConnectorClientBuildContext(
            connection=make_connection(vendor=vendor, protocol=protocol, endpoint_url=endpoint_url),
            resolved_auth=ResolvedConnectionAuth(),
            http_client=StubHttpClient({}),
            delivery_executor=delivery,
            message_publisher=publisher,
            sftp_transfer=sftp,
            clock=fixed_clock,
        ),
        delivery,
    )


@pytest.mark.unit
async def test_kafka_client_publishes_operation_through_delivery_ledger() -> None:
    publisher = RecordingMessagePublisher()
    ctx, delivery = _transport_ctx(
        "kafka",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="redpanda:9092",
        publisher=publisher,
    )
    client = build_kafka(ctx).unwrap()
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="command.dispatched",
            idempotency_key="idem-k-1",
            source_ref_type="COMMAND",
            source_ref_id="cmd-9",
            correlation_id="corr-k",
            record_count=1,
            payload={"action": "DISCONNECT"},
            endpoint_path="integrena.commands.v1",
        )
    )
    assert res.is_ok
    receipt = res.unwrap()
    assert receipt.external_id == "msg-1"
    assert receipt.delivery_ledger_id == "ig_dlv_1"
    assert publisher.published[0][0] == "integrena.commands.v1"
    assert delivery.requests[0].transport is DeliveryTransport.KAFKA


@pytest.mark.unit
async def test_kafka_client_delivers_batch_to_metadata_topic() -> None:
    publisher = RecordingMessagePublisher()
    ctx, delivery = _transport_ctx(
        "kafka",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="redpanda:9092",
        publisher=publisher,
    )
    client = build_kafka(ctx).unwrap()
    assert (await client.check_connection()).is_ok
    payload = b'{"ok":true}'
    res = await client.deliver_batch(
        WireBatchDispatchRequest(
            batch_id="bat-k-1",
            idempotency_key="idem-k-bat",
            source_ref_type="EXPORT",
            source_ref_id="bat-k-1",
            correlation_id="corr-k",
            record_count=1,
            payload_bytes=payload,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
            metadata={"topic": "integrena.exports.v1"},
        )
    )
    assert res.is_ok
    assert publisher.published[0][0] == "integrena.exports.v1"
    assert delivery.requests[0].transport is DeliveryTransport.KAFKA


@pytest.mark.unit
async def test_kafka_client_rejects_batch_digest_mismatch() -> None:
    publisher = RecordingMessagePublisher()
    ctx, _ = _transport_ctx(
        "kafka",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="redpanda:9092",
        publisher=publisher,
    )
    client = build_kafka(ctx).unwrap()
    res = await client.deliver_batch(
        WireBatchDispatchRequest(
            batch_id="b-bad-sha",
            idempotency_key="k-bad-sha",
            source_ref_type="EXPORT",
            source_ref_id="b-bad-sha",
            correlation_id="c-1",
            record_count=1,
            payload_bytes=b'{"ok":true}',
            payload_sha256="0" * 64,
            metadata={"topic": "integrena.exports.v1"},
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "BATCH_PAYLOAD_DIGEST_MISMATCH"


@pytest.mark.unit
@pytest.mark.parametrize("bad_topic", ["", "..", "bad topic!", "a/b"])
async def test_kafka_client_rejects_invalid_topic_name(bad_topic: str) -> None:
    publisher = RecordingMessagePublisher()
    ctx, _ = _transport_ctx(
        "kafka",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="redpanda:9092",
        publisher=publisher,
    )
    client = build_kafka(ctx).unwrap()
    assert (await client.fetch_entity_page("Events")).is_err
    payload = b"{}"
    res = await client.deliver_batch(
        WireBatchDispatchRequest(
            batch_id="b-bad-topic",
            idempotency_key="k-bad-topic",
            source_ref_type="EXPORT",
            source_ref_id="b-bad-topic",
            correlation_id="c-1",
            record_count=1,
            payload_bytes=payload,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
            metadata={"topic": bad_topic},
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_KAFKA_TOPIC"


@pytest.mark.unit
async def test_sftp_client_uploads_atomically_through_delivery_ledger() -> None:
    sftp = InMemorySftpTransfer()
    ctx, delivery = _transport_ctx(
        "sftp",
        protocol=ConnectionProtocol.SFTP,
        endpoint_url="sftp://files.example.com:22/drops",
        sftp=sftp,
    )
    client = build_sftp(ctx).unwrap()
    assert (await client.check_connection()).is_ok
    payload = b"id,value\n1,42\n"
    res = await client.deliver_batch(
        WireBatchDispatchRequest(
            batch_id="bat-sftp-1",
            idempotency_key="idem-sftp-1",
            source_ref_type="EXPORT",
            source_ref_id="bat-sftp-1",
            correlation_id="corr-sftp",
            record_count=1,
            payload_bytes=payload,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
            format_name="csv",
        )
    )
    assert res.is_ok
    assert res.unwrap().delivery_ledger_id == "ig_dlv_1"
    assert sftp.files["bat-sftp-1.csv"] == payload
    assert delivery.requests[0].transport is DeliveryTransport.SFTP


@pytest.mark.unit
async def test_sftp_client_cleans_up_unique_tmp_file_on_rename_failure() -> None:
    sftp = InMemorySftpTransfer(fail_on_rename=True)
    ctx, _ = _transport_ctx(
        "sftp",
        protocol=ConnectionProtocol.SFTP,
        endpoint_url="sftp://files.example.com:22/drops",
        sftp=sftp,
    )
    client = build_sftp(ctx).unwrap()
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="drop",
            idempotency_key="idem-sftp-fail",
            source_ref_type="EXPORT",
            source_ref_id="exp-1",
            correlation_id="corr-sftp",
            record_count=1,
            payload={"x": 1},
            endpoint_path="out/drop.json",
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "SFTP_UPLOAD_FAILED"
    assert len(sftp.removed) == 1
    assert sftp.removed[0].startswith("out/drop.json.")
    assert sftp.removed[0].endswith(".tmp")


@pytest.mark.unit
@pytest.mark.parametrize("bad_path", ["../../etc/cron.d/pwn", ".", "./", "out\n/drop.json"])
async def test_sftp_client_rejects_unsafe_remote_paths(bad_path: str) -> None:
    sftp = InMemorySftpTransfer()
    ctx, _ = _transport_ctx(
        "sftp",
        protocol=ConnectionProtocol.SFTP,
        endpoint_url="sftp://files.example.com:22/drops",
        sftp=sftp,
    )
    client = build_sftp(ctx).unwrap()
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="drop",
            idempotency_key="idem-sftp-bad",
            source_ref_type="EXPORT",
            source_ref_id="exp-2",
            correlation_id="corr-sftp",
            record_count=1,
            payload={"x": 1},
            endpoint_path=bad_path,
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_SFTP_REMOTE_PATH"
