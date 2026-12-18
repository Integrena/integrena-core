"""SRP unit tests for MdmCommandCallbackAdapter Kafka delivery and connection guards."""

from __future__ import annotations

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
)
from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    ConnectionCategory,
)
from energy.workflows.gateways.enterprise import MdmCommandCallbackAdapter

from ._disconnect_test_fakes import (
    FakeConnectionRepo,
    FakeHttpClient,
    FakeKafkaPublisher,
    StubDeliveryExecutor,
    make_batch,
    make_cmd,
    make_conn,
)


@pytest.mark.unit
async def test_mdm_callback_adapter_delivers_kafka_payload() -> None:
    pub = FakeKafkaPublisher()
    mdm_kafka = ConnectionSpec.create(
        slug="oracle_mdm",
        name="Oracle MDM Kafka",
        category=ConnectionCategory.MDM,
        vendor="oracle_mdm",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="redpanda:9092",
        auth_type=ConnectionAuthType.NONE,
        public_config_json={"callback_topic": "energy.mdm.callbacks"},
    ).unwrap()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((mdm_kafka,)),
        http_client=FakeHttpClient([]),
        delivery_executor=StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = make_batch(
        response_mode=CommandResponseMode.STREAMING,
        callback_transport=CommandTransport.KAFKA,
        callback_target="energy.mdm.callbacks",
    )
    cmd = make_cmd(batch.id)
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(cmd,),
        event_kind="COMMAND_RESULT",
        idempotency_key="mdm-cb-kafka:1",
        correlation_id="cor-cb-k",
    )
    assert res.is_ok
    assert len(pub.published) == 1
    assert pub.published[0][0] == "energy.mdm.callbacks"


@pytest.mark.unit
async def test_mdm_callback_adapter_blocks_unallowlisted_kafka_topic() -> None:
    pub = FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo(()),
        http_client=FakeHttpClient([]),
        delivery_executor=StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    for evil_topic in ("energy.hes.commands.landis_gyr", "memory://internal-bus"):
        batch = make_batch(
            callback_transport=CommandTransport.KAFKA,
            callback_target=evil_topic,
        )
        res = await adapter.deliver_command_callback(
            batch=batch,
            commands=(make_cmd(batch.id),),
            event_kind="AGGREGATED_FINAL",
            idempotency_key=f"evil:{evil_topic}",
            correlation_id="cor-evil",
        )
        assert res.is_err
        assert res.unwrap_err().code == "MDM_CALLBACK_TOPIC_NOT_ALLOWED"
    assert pub.published == []


@pytest.mark.unit
async def test_mdm_callback_kafka_fails_closed_when_slug_connection_inactive() -> None:
    inactive_conn = make_conn(
        conn_id="ig_conn_mdm_disabled",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-kafka.utility.example:9093",
        status=ConnectionStatus.DISABLED,
    )
    pub = FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((inactive_conn,)),
        http_client=FakeHttpClient([]),
        delivery_executor=StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target=None,
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-inactive",
        correlation_id="cor-inactive",
    )
    assert res.is_err
    assert res.unwrap_err().code == "BROKER_CONNECTION_INACTIVE"
    assert pub.published == []


@pytest.mark.unit
async def test_mdm_callback_kafka_fails_closed_when_multiple_active_ambiguous() -> None:
    mdm_a = make_conn(
        conn_id="ig_conn_mdm_a",
        slug="mdm-east",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-east.utility.example:9093",
    )
    mdm_b = make_conn(
        conn_id="ig_conn_mdm_b",
        slug="mdm-west",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-west.utility.example:9093",
    )
    pub = FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((mdm_a, mdm_b)),
        http_client=FakeHttpClient([]),
        delivery_executor=StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target=None,
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-ambiguous",
        correlation_id="cor-ambiguous",
    )
    assert res.is_err
    assert res.unwrap_err().code == "AMBIGUOUS_MDM_KAFKA_CONNECTION"
    assert pub.published == []


@pytest.mark.unit
async def test_mdm_callback_kafka_forwards_active_connection_to_publisher() -> None:
    mdm_conn = make_conn(
        conn_id="ig_conn_mdm_active",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-kafka.utility.example:9093",
        public_config_json={"callback_topic": "mdm.disconnect.results"},
    )
    pub = FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((mdm_conn,)),
        http_client=FakeHttpClient([]),
        delivery_executor=StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target="mdm.disconnect.results",
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-active",
        correlation_id="cor-active",
    )
    assert res.is_ok
    assert pub.connections == [mdm_conn]


@pytest.mark.unit
async def test_mdm_callback_kafka_defaults_topic_to_connection_callback_topic() -> None:
    mdm_conn = make_conn(
        conn_id="ig_conn_mdm_default_topic",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-kafka.utility.example:9093",
        public_config_json={"callback_topic": "mdm.custom.callbacks"},
    )
    pub = FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((mdm_conn,)),
        http_client=FakeHttpClient([]),
        delivery_executor=StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target=None,
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-default-topic",
        correlation_id="cor-default-topic",
    )
    assert res.is_ok
    assert pub.published[0][0] == "mdm.custom.callbacks"
    assert pub.connections == [mdm_conn]


@pytest.mark.unit
async def test_mdm_callback_kafka_fails_closed_on_single_active_vendor_mismatch() -> None:
    other_mdm = make_conn(
        conn_id="ig_conn_other_mdm",
        slug="itron-mdm-kafka",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="itron_ee",
        endpoint_url="itron-mdm.utility.example:9093",
    )
    pub = FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((other_mdm,)),
        http_client=FakeHttpClient([]),
        delivery_executor=StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target=None,
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-mismatch",
        correlation_id="cor-mismatch",
    )
    assert res.is_err
    assert res.unwrap_err().code == "MDM_KAFKA_CONNECTION_MISMATCH"
    assert pub.published == []


@pytest.mark.unit
async def test_mdm_callback_kafka_fails_closed_when_all_non_matching_connections_inactive() -> None:
    inactive_other = make_conn(
        conn_id="ig_conn_mdm_other_disabled",
        slug="mdm-east",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-east.utility.example:9093",
        status=ConnectionStatus.DISABLED,
    )
    pub = FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=FakeConnectionRepo((inactive_other,)),
        http_client=FakeHttpClient([]),
        delivery_executor=StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target=None,
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-all-inactive",
        correlation_id="cor-all-inactive",
    )
    assert res.is_err
    assert res.unwrap_err().code == "BROKER_CONNECTION_INACTIVE"
    assert pub.published == []
