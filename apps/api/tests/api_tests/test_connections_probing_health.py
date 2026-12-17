"""Focused SRP unit tests for Connection protocol probes and RepositoryConnectionHealthAdapter."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest
from temporalio.client import Client

from api.adapters.cert_health import RepositoryConnectionHealthAdapter
from api.adapters.temporal_ops import TemporalOpsAdapter
from api.application.connections import TestConnectionUseCase
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionTestStatus,
)
from energy_canonical import ConnectionCategory
from temporal import TemporalConnectionConfig

from ._connection_test_fakes import (
    FakeDiscoveryConnector,
    FakeSecretProvider,
    InMemoryConnectionRepo,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_kafka_forbids_plaintext_when_allow_http_false() -> None:
    repo = InMemoryConnectionRepo()
    kafka_conn = ConnectionSpec.create(
        slug="itron-kafka-plain",
        name="Itron Kafka Plain",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9092",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    repo.connections[kafka_conn.id] = kafka_conn

    res = await TestConnectionUseCase(
        connection_repo=repo,
        discovery_connector=None,
        allow_http_endpoints=False,
    ).execute(kafka_conn.id)
    assert res.is_err
    assert res.unwrap_err().code == "PLAINTEXT_BROKER_FORBIDDEN"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_kafka_validates_sasl_secret_before_tcp_probe() -> None:
    repo = InMemoryConnectionRepo()
    kafka_conn = ConnectionSpec.create(
        slug="itron-kafka-sasl",
        name="Itron Kafka SASL",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="missing_kafka_secret",
    ).unwrap()
    repo.connections[kafka_conn.id] = kafka_conn

    res = await TestConnectionUseCase(
        connection_repo=repo,
        discovery_connector=None,
        secret_provider=FakeSecretProvider({}),
        allow_http_endpoints=False,
    ).execute(kafka_conn.id)
    assert res.is_err
    assert res.unwrap_err().code == "CONNECTION_SECRET_MISSING"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cert_health_adapter_accepts_directory_mtls_cert_path(tmp_path: Path) -> None:
    sub = tmp_path / "hes-dir"
    sub.mkdir()
    (sub / "client.crt").write_text("not-a-pem", encoding="utf-8")
    conn_repo = InMemoryConnectionRepo()
    conn = ConnectionSpec.create(
        slug="hes-dir-mtls",
        name="HES Dir mTLS",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9093",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="hes-dir",
    ).unwrap()
    conn_repo.connections[conn.id] = conn

    adapter = RepositoryConnectionHealthAdapter(
        connection_repo=conn_repo, allowed_cert_root=tmp_path
    )
    items = await adapter.list_connection_health()
    assert len(items) == 1
    assert items[0].cert_status.value == "ERROR"
    assert items[0].detail is not None
    assert "not a regular file" not in items[0].detail
    assert "not found" not in items[0].detail.lower()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cert_health_adapter_blocks_symlink_escaped_directory(tmp_path: Path) -> None:
    allowed_dir = tmp_path / "mtls"
    allowed_dir.mkdir()
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    (allowed_dir / "escape-dir").symlink_to(outside_dir)

    conn_repo = InMemoryConnectionRepo()
    conn = ConnectionSpec.create(
        slug="hes-escape-dir",
        name="HES Escape Dir",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9093",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="escape-dir",
    ).unwrap()
    conn_repo.connections[conn.id] = conn

    adapter = RepositoryConnectionHealthAdapter(
        connection_repo=conn_repo, allowed_cert_root=allowed_dir
    )
    items = await adapter.list_connection_health()
    assert len(items) == 1
    assert items[0].cert_status.value == "ERROR"
    assert items[0].detail is not None
    assert "allowed_cert_root" in items[0].detail


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_rest_mtls_preflight_persists_cert_error() -> None:
    repo = InMemoryConnectionRepo()
    rest_conn = ConnectionSpec.create(
        slug="rest-mtls-missing",
        name="REST mTLS Missing",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.example/api",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="client.crt",
    ).unwrap()
    rest_conn = replace(rest_conn, last_test_status=ConnectionTestStatus.HEALTHY)
    repo.connections[rest_conn.id] = rest_conn

    res = await TestConnectionUseCase(
        connection_repo=repo,
        discovery_connector=FakeDiscoveryConnector(),
        mtls_configured=False,
    ).execute(rest_conn.id)
    assert res.is_err
    assert res.unwrap_err().code == "MTLS_BUNDLE_UNAVAILABLE"
    assert repo.connections[rest_conn.id].last_test_status is ConnectionTestStatus.CERT_ERROR


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_rejects_out_of_range_kafka_port() -> None:
    repo = InMemoryConnectionRepo()
    bad_kafka = ConnectionSpec(
        id="ig_conn_bad_kport",
        slug="bad-kport",
        name="Bad KPort",
        category=ConnectionCategory.HES.value,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:99999",
        auth_type=ConnectionAuthType.NONE,
    )
    repo.connections[bad_kafka.id] = bad_kafka

    probe = TestConnectionUseCase(
        connection_repo=repo,
        discovery_connector=None,
        allow_http_endpoints=True,
    )
    k_res = await probe.execute(bad_kafka.id)
    assert k_res.is_ok
    assert k_res.unwrap().status is ConnectionTestStatus.UNREACHABLE
    assert "INVALID_KAFKA_PORT" in k_res.unwrap().detail


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_rejects_out_of_range_sftp_port() -> None:
    repo = InMemoryConnectionRepo()
    bad_sftp = ConnectionSpec(
        id="ig_conn_bad_sport",
        slug="bad-sport",
        name="Bad SPort",
        category=ConnectionCategory.GATEWAY.value,
        vendor="sftp",
        protocol=ConnectionProtocol.SFTP,
        endpoint_url="SFTP://files.utility.example:0/drops",
        auth_type=ConnectionAuthType.NONE,
    )
    repo.connections[bad_sftp.id] = bad_sftp

    probe = TestConnectionUseCase(
        connection_repo=repo,
        discovery_connector=None,
        allow_http_endpoints=True,
    )
    s_res = await probe.execute(bad_sftp.id)
    assert s_res.is_ok
    assert s_res.unwrap().status is ConnectionTestStatus.UNREACHABLE
    assert "INVALID_SFTP_PORT" in s_res.unwrap().detail


@pytest.mark.unit
@pytest.mark.asyncio
async def test_temporal_ops_adapter_sync_methods_fail_closed_when_unreachable() -> None:
    async def _failing_connector(_cfg: TemporalConnectionConfig) -> Client:
        raise RuntimeError("temporal offline")

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="127.0.0.1:7233"),
        connection_entity_sync_workflow_name="energy.ConnectionEntitySyncWorkflow",
        client_connector=_failing_connector,
    )
    assert (
        await adapter.upsert_sync_schedule(
            schedule_id="s1",
            connection_id="c1",
            connection_entity_id="e1",
            schedule_interval="15m",
        )
    ).is_err
    assert (await adapter.delete_sync_schedule(schedule_id="s1")).is_err
    assert (
        await adapter.trigger_connection_entity_sync(
            connection_id="c1",
            connection_entity_id="e1",
            trigger_type="MANUAL",
            correlation_id="corr-1",
        )
    ).is_err
