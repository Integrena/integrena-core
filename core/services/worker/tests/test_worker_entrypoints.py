"""Unit tests for the standalone apps/worker composition root, CLI runner, and catalogs."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType, ModuleType
from typing import cast

import pytest
from temporalio.client import Client, WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.worker import Worker

from config import RuntimeSettings
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
    DatabaseProviderConnectionRepository,
)
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryReceipt,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy_canonical import (
    ConnectionCategory,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy_connectors.enterprise import (
    ConnectionBackedOmsPublisher,
    resolve_oms_outages_endpoint,
)
from energy_workflows.contracts import (
    DEFAULT_OUTAGE_CONSUMER_GROUP,
    OUTAGE_TELEMETRY_TRIGGER_NAME,
)
from http_client import HttpResponseSnapshot, resolve_mtls_config_from_dir
from plugins.worker import WorkerPlatformContext, WorkerPluginBundle, WorkerSolutionPlugin
from pubsub import (
    BatchDisposition,
    ConsumerVerdict,
    KafkaSaslMechanism,
    KafkaSecurityProtocol,
    ReceivedMessage,
)
from seedwork import DomainError, JsonValue, Result, ValidationError
from temporal import (
    ActivityQueueTarget,
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    StreamMessageCoordinateDto,
    WorkflowTaskQueue,
    collect_activities_for_tier,
    resolve_activity_name,
)
from worker import __main__ as worker_main
from worker import runner as worker_runner
from worker.catalog import default_cell_workflow_catalog
from worker.dependencies import (
    build_kafka_security_config,
    build_temporal_connection_config,
    build_worker_dependencies,
    validate_worker_startup_config,
)
from worker.runner import (
    WorkerMode,
    WorkerTierOption,
    parse_worker_cli_args,
    run_stream_consumer_loop,
    run_until_shutdown,
)
from worker.stream_bridge import (
    TemporalStreamBridge,
    build_stream_batch_chunks,
    outcome_to_batch_disposition,
)


@pytest.mark.unit
def test_parse_temporal_cli_args_reads_env_defaults() -> None:
    opts = parse_worker_cli_args(
        ["temporal", "--check-config"],
        environ={
            "INTEGRENA_WORKER_TIER": "batch",
            "INTEGRENA_EGRESS_MAX_RPS": "12.5",
        },
    )
    assert opts.mode is WorkerMode.TEMPORAL
    assert opts.check_config is True
    assert opts.tier is WorkerTierOption.BATCH
    assert opts.egress_slug is None
    assert opts.max_rps == 12.5


@pytest.mark.unit
def test_parse_stream_cli_args_reads_env_defaults() -> None:
    opts = parse_worker_cli_args(
        ["stream", "--check-config"],
        environ={
            "INTEGRENA_STREAM_TRIGGER": "outage_telemetry",
            "INTEGRENA_STREAM_TOPIC": "custom.outages",
            "INTEGRENA_STREAM_CONSUMER_GROUP": "custom-group",
        },
    )
    assert opts.mode is WorkerMode.STREAM
    assert opts.check_config is True
    assert opts.stream_trigger == "outage_telemetry"
    assert opts.stream_topic == "custom.outages"
    assert opts.stream_consumer_group == "custom-group"
    assert opts.enable_critical_worker is False


@pytest.mark.unit
def test_parse_stream_cli_args_opt_in_critical_worker() -> None:
    opts = parse_worker_cli_args(["stream", "--enable-critical-worker"], environ={})
    assert opts.mode is WorkerMode.STREAM
    assert opts.enable_critical_worker is True


@pytest.mark.unit
def test_parse_stream_cli_args_defaults_to_all_registered_triggers() -> None:
    opts = parse_worker_cli_args(["stream", "--check-config"], environ={})
    assert opts.mode is WorkerMode.STREAM
    assert opts.stream_trigger is None
    assert opts.stream_topic is None
    assert opts.stream_consumer_group is None


@pytest.mark.unit
def test_parse_temporal_cli_args_explicit_tier_overrides_ambient_env_egress() -> None:
    opts = parse_worker_cli_args(
        ["temporal", "--tier", "default"],
        environ={"INTEGRENA_EGRESS_SLUG": "itron"},
    )
    assert opts.tier is WorkerTierOption.DEFAULT
    assert opts.egress_slug is None


@pytest.mark.unit
def test_parse_temporal_cli_args_explicit_egress_overrides_ambient_env_tier() -> None:
    opts = parse_worker_cli_args(
        ["temporal", "--egress", "ITRON"],
        environ={"INTEGRENA_WORKER_TIER": "batch"},
    )
    assert opts.egress_slug == "itron"
    assert opts.tier is WorkerTierOption.DEFAULT


@pytest.mark.unit
@pytest.mark.parametrize("blank_slug", ["", "   "])
def test_parse_temporal_cli_args_rejects_blank_egress_flag(blank_slug: str) -> None:
    with pytest.raises(ValueError, match="connection_slug"):
        parse_worker_cli_args(["temporal", "--egress", blank_slug], environ={})


@pytest.mark.unit
def test_parse_temporal_cli_args_rejects_conflicting_env_selection() -> None:
    with pytest.raises(ValueError, match="INTEGRENA_WORKER_TIER and INTEGRENA_EGRESS_SLUG"):
        parse_worker_cli_args(
            ["temporal"],
            environ={
                "INTEGRENA_WORKER_TIER": "batch",
                "INTEGRENA_EGRESS_SLUG": "itron",
            },
        )


@pytest.mark.unit
def test_parse_temporal_cli_args_rejects_conflicting_cli_flags() -> None:
    with pytest.raises(ValueError, match="Cannot specify both --tier and --egress"):
        parse_worker_cli_args(["temporal", "--tier", "default", "--egress", "itron"], environ={})


@pytest.mark.unit
def test_parse_temporal_cli_args_rejects_non_positive_max_rps() -> None:
    with pytest.raises(ValueError, match="max_rps must be a finite number > 0"):
        parse_worker_cli_args(["temporal", "--egress", "itron", "--max-rps", "0"], environ={})


@pytest.mark.unit
def test_build_temporal_connection_config_defaults_without_tls() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    plain = build_temporal_connection_config(settings, identity="test-worker", environ={})
    assert plain.target_host == settings.temporal_address
    assert plain.namespace == settings.temporal_namespace
    assert plain.identity == "test-worker"
    assert plain.tls is None


@pytest.mark.unit
def test_build_temporal_connection_config_loads_mtls_env_paths() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    mtls = build_temporal_connection_config(
        settings,
        identity="mtls-worker",
        environ={
            "INTEGRENA_TEMPORAL_TLS_CA_CERT": "/certs/ca.crt",
            "INTEGRENA_TEMPORAL_TLS_CLIENT_CERT": "/certs/client.crt",
            "INTEGRENA_TEMPORAL_TLS_CLIENT_KEY": "/certs/client.key",
            "INTEGRENA_TEMPORAL_TLS_DOMAIN": "temporal.utility.internal",
        },
    )
    assert mtls.tls is not None
    assert mtls.tls.ca_cert_path == "/certs/ca.crt"
    assert mtls.tls.client_cert_path == "/certs/client.crt"
    assert mtls.tls.client_key_path == "/certs/client.key"
    assert mtls.tls.domain == "temporal.utility.internal"


@pytest.mark.unit
def test_build_kafka_security_config_defaults_to_ssl_in_non_local_env() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "prod",
            "INTEGRENA_INSTANCE_ID": "acme-power",
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@pg.internal:5432/integrena",
            "INTEGRENA_TEMPORAL_ADDRESS": "temporal.internal:7233",
            "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS": "kafka.internal:9094",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "https://s3.us-east-1.amazonaws.com",
            "INTEGRENA_OBJECT_STORE_BUCKET": "acme-data",
            "INTEGRENA_ICEBERG_REST_URI": "https://polaris.internal/api/catalog",
            "INTEGRENA_OIDC_ISSUER_URL": "https://idp.internal/realms/integrena",
            "INTEGRENA_OIDC_JWKS_URI": "https://idp.internal/certs",
            "INTEGRENA_OIDC_AUDIENCE": "integrena-api",
            "INTEGRENA_SECRETS_DIR": "/var/run/integrena/secrets",
        }
    )
    sec = build_kafka_security_config(settings, environ={})
    assert sec.protocol is KafkaSecurityProtocol.SSL


@pytest.mark.unit
def test_build_kafka_security_config_parses_sasl_ssl_env() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    sec = build_kafka_security_config(
        settings,
        environ={
            "INTEGRENA_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "INTEGRENA_KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
            "INTEGRENA_KAFKA_SASL_USERNAME": "stream-user",
            "INTEGRENA_KAFKA_SASL_PASSWORD": "stream-password",
            "INTEGRENA_KAFKA_CA_FILE": "/etc/ssl/certs/ca.crt",
        },
    )
    assert sec.protocol is KafkaSecurityProtocol.SASL_SSL
    assert sec.sasl_mechanism is KafkaSaslMechanism.SCRAM_SHA_512
    assert sec.ca_file == "/etc/ssl/certs/ca.crt"


class _StubConnectionRepo:
    def __init__(self, connections: tuple[ConnectionSpec, ...]) -> None:
        self._connections = connections

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return self._connections


class _StubSecretProvider:
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        if secret_ref not in self._secrets:
            return Result.fail(
                ValidationError(
                    code="SECRET_NOT_FOUND",
                    message=f"Secret '{secret_ref}' not found.",
                )
            )
        return Result.ok(self._secrets[secret_ref])


class _RecordingHttpClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict[str, str]]] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: dict[str, JsonValue] | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        del json_body, content, content_factory, params
        self.calls.append((method, url, dict(headers or {})))
        return Result.ok(
            HttpResponseSnapshot(
                status_code=200,
                body_bytes=b'{"ackId":"OMS-ACK-001"}',
                headers={},
                url=url,
                attempts=1,
            )
        )


class _PassThroughDeliveryExecutor:
    async def execute(
        self,
        request: DeliveryExecutionRequest,
        transport_call: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        transport_res = await transport_call()
        if transport_res.is_err:
            return Result.fail(transport_res.unwrap_err().error)
        outcome = transport_res.unwrap()
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id="ig_dlv_test_001",
                idempotency_key=request.idempotency_key,
                target_system=request.target_system,
                transport=DeliveryTransport.REST,
                http_status_code=outcome.http_status_code,
                external_ack_id=outcome.external_ack_id,
                was_idempotent_replay=False,
            )
        )


def _sample_outage_record() -> MeterEvent:
    now = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)
    return MeterEvent(
        id="ig_mev_test_001",
        external_event_id="EXT-OUT-001",
        meter_serial="MTR-0001",
        service_point_id="SP-0001",
        transformer_id="TX-001",
        feeder_id="FDR-01",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.FEEDER,
        status=MeterEventStatus.OPEN,
        detected_at_utc=now,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_backed_oms_publisher_fails_closed_when_no_active_oms_connection() -> None:
    publisher = ConnectionBackedOmsPublisher(
        connection_repo=_StubConnectionRepo(()),
        http_client=_RecordingHttpClient(),
        delivery_executor=_PassThroughDeliveryExecutor(),
    )
    res = await publisher.publish_outages((_sample_outage_record(),), idempotency_key="idem-1")
    assert res.is_err
    assert res.unwrap_err().code == "OMS_CONNECTION_NOT_CONFIGURED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_backed_oms_publisher_resolves_active_connection_and_api_key() -> None:
    now = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)
    oms_conn = ConnectionSpec(
        id="ig_con_oms_1",
        slug="utility-oms",
        name="Utility OMS",
        category=ConnectionCategory.OMS,
        vendor="utility_oms",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/oms/core",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref="oms_api_key",
        status=ConnectionStatus.ACTIVE,
        created_at_utc=now,
        updated_at_utc=now,
    )
    http = _RecordingHttpClient()
    publisher = ConnectionBackedOmsPublisher(
        connection_repo=_StubConnectionRepo((oms_conn,)),
        http_client=http,
        delivery_executor=_PassThroughDeliveryExecutor(),
        secret_provider=_StubSecretProvider({"oms_api_key": "secret-oms-token"}),
    )
    res = await publisher.publish_outages((_sample_outage_record(),), idempotency_key="idem-2")
    assert res.is_ok
    assert res.unwrap().external_ack_id == "OMS-ACK-001"
    assert len(http.calls) == 1
    method, url, headers = http.calls[0]
    assert method == "POST"
    assert url == resolve_oms_outages_endpoint("http://127.0.0.1:9100/oms/core")
    assert url == "http://127.0.0.1:9100/oms/core/oms/v1/outages"
    assert headers["X-API-Key"] == "secret-oms-token"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_constructs_valid_adapters() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://worker-test",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        assert deps.object_storage.base_uri == "memory://worker-test"
        assert len(deps.plugin_bundles) == 1
        assert deps.plugin_bundles[0].plugin_name == "energy"
        assert len(deps.all_activity_handlers()) >= 9
        trigger_spec = default_cell_workflow_catalog(("energy",)).stream_trigger(
            OUTAGE_TELEMETRY_TRIGGER_NAME
        )
        assert trigger_spec is not None
        assert trigger_spec.workflow_type_name == "energy.OutageBatchWorkflow"
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_until_shutdown_exits_when_runner_completes() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    ran = False

    async def _runner(shutdown_event: asyncio.Event) -> None:
        nonlocal ran
        ran = True
        assert not shutdown_event.is_set()

    await run_until_shutdown(_runner, role_name="test-worker", settings=settings)
    assert ran is True


@pytest.mark.unit
@pytest.mark.parametrize(
    "cli_args",
    [
        ["temporal", "--tier", "all", "--check-config"],
        ["temporal", "--tier", "critical", "--check-config"],
        ["temporal", "--tier", "default", "--check-config"],
        ["temporal", "--tier", "batch", "--check-config"],
        ["temporal", "--egress", "itron", "--max-rps", "10", "--check-config"],
        ["stream", "--check-config"],
        ["stream", "--trigger", "outage_telemetry", "--check-config"],
    ],
)
def test_worker_entrypoint_check_config_returns_zero(
    monkeypatch: pytest.MonkeyPatch,
    cli_args: list[str],
) -> None:
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    assert worker_main.main(cli_args) == 0


@pytest.mark.unit
def test_resolve_mtls_config_from_dir_loads_complete_bundle(tmp_path: Path) -> None:
    (tmp_path / "client.crt").write_text("CERT", encoding="utf-8")
    (tmp_path / "client.key").write_text("KEY", encoding="utf-8")
    (tmp_path / "ca.crt").write_text("CA", encoding="utf-8")
    cfg = resolve_mtls_config_from_dir(tmp_path)
    assert cfg is not None
    assert cfg.client_cert_path == str(tmp_path / "client.crt")
    assert cfg.client_key_path == str(tmp_path / "client.key")
    assert cfg.ca_bundle_path == str(tmp_path / "ca.crt")


@pytest.mark.unit
def test_resolve_mtls_config_from_dir_rejects_partial_bundle(tmp_path: Path) -> None:
    (tmp_path / "client.crt").write_text("CERT", encoding="utf-8")
    with pytest.raises(ValueError, match="Incomplete mTLS bundle"):
        resolve_mtls_config_from_dir(tmp_path)


@pytest.mark.unit
def test_check_config_rejects_incomplete_mtls_bundle(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    (tmp_path / "client.crt").write_text("CERT", encoding="utf-8")
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    monkeypatch.setenv("INTEGRENA_MTLS_DIR", str(tmp_path))
    with pytest.raises(ValueError, match="Incomplete mTLS bundle"):
        worker_main.main(["temporal", "--tier", "default", "--check-config"])


@pytest.mark.unit
def test_check_config_rejects_malformed_connector_manifest(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    bad_manifest = tmp_path / "connectors.json"
    bad_manifest.write_text("{not-json", encoding="utf-8")
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    monkeypatch.setenv("INTEGRENA_CONNECTORS_MANIFEST_PATH", str(bad_manifest))
    with pytest.raises(json.JSONDecodeError):
        worker_main.main(["temporal", "--tier", "batch", "--check-config"])


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_reads_manifest_from_cell_settings(
    tmp_path: Path,
) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "itron": {
                        "endpoint_url": "https://itron.utility.internal/soap",
                        "max_rps": 10,
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://settings-manifest-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        assert len(deps.plugin_bundles) == 1
        assert deps.plugin_bundles[0].plugin_name == "energy"
        assert deps.egress_rate_limits["itron"] == 10.0
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_platform_only_mode_skips_empty_batch_tier(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded = _install_recording_worker_builders(monkeypatch)
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_SOLUTIONS": "",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://platform-only-worker",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        assert deps.plugin_bundles == ()
        workers, task_queues = worker_runner._build_temporal_workers(
            client=cast("Client", object()),
            settings=settings,
            options=parse_worker_cli_args(["temporal", "--tier", "all"]),
            deps=deps,
        )
        assert len(workers) == 2
        assert task_queues == ["critical", "default"]
        assert recorded == [("critical", None), ("default", None)]
    finally:
        await deps.aclose()


def _install_recording_worker_builders(
    monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[str, float | None]]:
    recorded: list[tuple[str, float | None]] = []

    def _record_critical(**_kwargs: object) -> Worker:
        recorded.append(("critical", None))
        return cast("Worker", object())

    def _record_default(**_kwargs: object) -> Worker:
        recorded.append(("default", None))
        return cast("Worker", object())

    def _record_batch(**_kwargs: object) -> Worker:
        recorded.append(("batch", None))
        return cast("Worker", object())

    def _record_egress(**kwargs: object) -> Worker:
        slug = str(kwargs["connection_slug"])
        raw_rps = kwargs.get("max_requests_per_second")
        rps = float(raw_rps) if isinstance(raw_rps, int | float) else None
        recorded.append((f"egress.{slug}", rps))
        return cast("Worker", object())

    monkeypatch.setattr(worker_runner, "build_critical_worker", _record_critical)
    monkeypatch.setattr(worker_runner, "build_default_worker", _record_default)
    monkeypatch.setattr(worker_runner, "build_batch_worker", _record_batch)
    monkeypatch.setattr(worker_runner, "build_egress_worker", _record_egress)
    return recorded


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_temporal_workers_all_tier_registers_all_queues(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "itron": {
                        "endpoint_url": "https://itron.utility.internal/soap",
                        "max_rps": 10,
                    },
                    "landis_gyr": {
                        "base_url": "https://lg.utility.internal",
                        "max_rps": 100,
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://tier-all-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    recorded = _install_recording_worker_builders(monkeypatch)
    deps = await build_worker_dependencies(settings)
    try:
        opts = parse_worker_cli_args(["temporal", "--tier", "all"], environ={})
        workers, queues = worker_runner._build_temporal_workers(
            client=cast("Client", object()),
            settings=settings,
            options=opts,
            deps=deps,
        )
        assert queues == ["critical", "default", "batch", "egress.itron", "egress.landis_gyr"]
        assert len(workers) == 5
        assert recorded == [
            ("critical", None),
            ("default", None),
            ("batch", None),
            ("egress.itron", 10.0),
            ("egress.landis_gyr", 100.0),
        ]
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tier_arg", "expected_queue"),
    [
        ("critical", "critical"),
        ("default", "default"),
        ("batch", "batch"),
    ],
)
async def test_build_temporal_workers_single_tier_isolates_queue(
    monkeypatch: pytest.MonkeyPatch,
    tier_arg: str,
    expected_queue: str,
) -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://single-tier-test",
        }
    )
    recorded = _install_recording_worker_builders(monkeypatch)
    deps = await build_worker_dependencies(settings)
    try:
        opts = parse_worker_cli_args(["temporal", "--tier", tier_arg], environ={})
        workers, queues = worker_runner._build_temporal_workers(
            client=cast("Client", object()),
            settings=settings,
            options=opts,
            deps=deps,
        )
        assert queues == [expected_queue]
        assert len(workers) == 1
        assert recorded == [(expected_queue, None)]
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_temporal_workers_egress_cli_max_rps_overrides_manifest(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "itron": {
                        "endpoint_url": "https://itron.utility.internal/soap",
                        "max_rps": 10,
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://egress-override-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    recorded = _install_recording_worker_builders(monkeypatch)
    deps = await build_worker_dependencies(settings)
    try:
        opts_manifest = parse_worker_cli_args(["temporal", "--egress", "itron"], environ={})
        _, queues_manifest = worker_runner._build_temporal_workers(
            client=cast("Client", object()),
            settings=settings,
            options=opts_manifest,
            deps=deps,
        )
        opts_override = parse_worker_cli_args(
            ["temporal", "--egress", "itron", "--max-rps", "42"],
            environ={},
        )
        _, queues_override = worker_runner._build_temporal_workers(
            client=cast("Client", object()),
            settings=settings,
            options=opts_override,
            deps=deps,
        )
        assert queues_manifest == ["egress.itron"]
        assert queues_override == ["egress.itron"]
        assert recorded == [("egress.itron", 10.0), ("egress.itron", 42.0)]
    finally:
        await deps.aclose()


@pytest.mark.unit
def test_default_cell_workflow_catalog_discovers_all_12_tiered_workflows() -> None:
    catalog = default_cell_workflow_catalog(("energy",))
    names = catalog.workflow_type_names()
    assert len(catalog.all_workflows()) == 12
    assert {names[wf] for wf in catalog.workflows_for_tier(WorkflowTaskQueue.CRITICAL)} == {
        "energy.OutageBatchWorkflow",
        "energy.OutageEscalationSweepWorkflow",
        "platform.CriticalNotificationDispatchWorkflow",
    }
    assert {names[wf] for wf in catalog.workflows_for_tier(WorkflowTaskQueue.DEFAULT)} == {
        "energy.ConnectionEntitySyncWorkflow",
        "energy.HesVendorExtractChildWorkflow",
        "energy.MdmHesExtractWorkflow",
        "energy.MeterAssetSyncWorkflow",
        "energy.RemoteDisconnectBatchWorkflow",
        "energy.ReplayWorkflow",
        "energy.ServiceOrderSyncWorkflow",
        "energy.WorkOrderSyncWorkflow",
        "platform.NotificationDispatchWorkflow",
    }
    assert catalog.workflows_for_tier(WorkflowTaskQueue.BATCH) == ()


@pytest.mark.unit
def test_default_cell_workflow_catalog_discovers_outage_stream_trigger() -> None:
    catalog = default_cell_workflow_catalog(("energy",))
    spec = catalog.stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    assert spec.consumer_group == DEFAULT_OUTAGE_CONSUMER_GROUP
    assert spec.workflow_type_name == "energy.OutageBatchWorkflow"
    assert spec.task_queue is WorkflowTaskQueue.CRITICAL


def _sample_stream_messages(count: int = 4) -> list[ReceivedMessage]:
    now = datetime(2026, 6, 1, 10, 0, tzinfo=UTC)
    return [
        ReceivedMessage(
            topic="energy.outages.realtime",
            ack_token=f"0:{i}",
            key=f"M-{i}",
            payload_bytes=b'{"x":1}' * 50,
            headers={},
            timestamp_utc=now,
            message_id=f"id-{i}",
            partition=0,
            offset=i,
        )
        for i in range(count)
    ]


@pytest.mark.unit
def test_build_stream_batch_chunks_splits_by_wire_byte_budget() -> None:
    spec = default_cell_workflow_catalog(("energy",)).stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    chunks = build_stream_batch_chunks(spec, _sample_stream_messages(4), max_chunk_wire_bytes=1600)
    assert len(chunks) == 2
    assert sum(len(c.messages) for c in chunks) == 4


@pytest.mark.unit
def test_outcome_to_batch_disposition_maps_nack_batch_to_nack_all() -> None:
    disposition = outcome_to_batch_disposition(
        StreamBatchWorkflowOutcome(received_count=1, nack_batch=True)
    )
    assert disposition.default_verdict is ConsumerVerdict.NACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_temporal_stream_bridge_routes_rejected_coordinates_to_dlq() -> None:
    spec = default_cell_workflow_catalog(("energy",)).stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    msgs = _sample_stream_messages(2)
    dispatched: list[StreamBatchWorkflowInput] = []

    async def _dispatch_ok(inp: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        dispatched.append(inp)
        return StreamBatchWorkflowOutcome(
            received_count=len(inp.messages),
            processed_count=len(inp.messages) - 1,
            rejected_coordinates=(StreamMessageCoordinateDto(ack_token=inp.messages[0].ack_token),),
        )

    bridge = TemporalStreamBridge(trigger=spec, dispatch_workflow=_dispatch_ok)
    assert (await bridge.handle_batch(())).default_verdict is ConsumerVerdict.ACK
    disp = await bridge.handle_batch(msgs)
    assert isinstance(disp, BatchDisposition)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(msgs[1]) is ConsumerVerdict.ACK
    assert len(dispatched) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_temporal_stream_bridge_nacks_batch_on_connection_error() -> None:
    spec = default_cell_workflow_catalog(("energy",)).stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None

    async def _dispatch_raise(_inp: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        raise ConnectionError("temporal unreachable")

    bridge = TemporalStreamBridge(trigger=spec, dispatch_workflow=_dispatch_raise)
    assert (
        await bridge.handle_batch(_sample_stream_messages(1))
    ).default_verdict is ConsumerVerdict.NACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_temporal_stream_bridge_rejects_oversized_messages_before_dispatch() -> None:
    spec = default_cell_workflow_catalog(("energy",)).stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    msgs = _sample_stream_messages(2)

    async def _dispatch_ok(inp: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        return StreamBatchWorkflowOutcome(
            received_count=len(inp.messages),
            processed_count=len(inp.messages),
        )

    bridge = TemporalStreamBridge(trigger=spec, dispatch_workflow=_dispatch_ok)
    oversized_msg = ReceivedMessage(
        topic="energy.outages.realtime",
        ack_token="0:99",
        key="M-BIG",
        payload_bytes=b"x" * 1_200_000,
        headers={},
        timestamp_utc=datetime(2026, 6, 1, 10, 0, tzinfo=UTC),
        message_id="id-big",
        partition=0,
        offset=99,
    )
    mixed_disp = await bridge.handle_batch([oversized_msg, msgs[1]])
    assert mixed_disp.verdict_for(oversized_msg) is ConsumerVerdict.REJECT
    assert mixed_disp.verdict_for(msgs[1]) is ConsumerVerdict.ACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_temporal_stream_bridge_rejects_non_retryable_workflow_failure() -> None:
    spec = default_cell_workflow_catalog(("energy",)).stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    msgs = _sample_stream_messages(1)

    async def _dispatch_terminal(_inp: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        raise WorkflowFailureError(
            cause=ApplicationError("invalid payload", type="VALIDATION_ERROR", non_retryable=True)
        )

    bridge = TemporalStreamBridge(trigger=spec, dispatch_workflow=_dispatch_terminal)
    disp = await bridge.handle_batch(msgs)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.REJECT


@pytest.mark.unit
@pytest.mark.asyncio
async def test_collect_activities_for_cell_handlers_isolates_all_4_queue_targets() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://tier-activity-collect-test",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        handlers = deps.all_activity_handlers()
        critical_names = [
            resolve_activity_name(fn)
            for fn in collect_activities_for_tier(handlers, ActivityQueueTarget.CRITICAL)
        ]
        default_names = [
            resolve_activity_name(fn)
            for fn in collect_activities_for_tier(handlers, ActivityQueueTarget.DEFAULT)
        ]
        batch_names = [
            resolve_activity_name(fn)
            for fn in collect_activities_for_tier(handlers, ActivityQueueTarget.BATCH)
        ]
        egress_names = [
            resolve_activity_name(fn)
            for fn in collect_activities_for_tier(handlers, ActivityQueueTarget.EGRESS)
        ]
        assert critical_names == [
            "platform.compile_notification",
            "platform.deliver_notification_channel",
        ]
        combined_critical = collect_activities_for_tier(
            deps.build_critical_activity_handlers(temporal_client=cast("Client", object())),
            ActivityQueueTarget.CRITICAL,
        )
        default_cell_workflow_catalog(("energy",)).validate_activities_for_tier(
            WorkflowTaskQueue.CRITICAL,
            combined_critical,
        )
        assert [resolve_activity_name(fn) for fn in combined_critical] == [
            "energy.process_outage_batch",
            "energy.sweep_overdue_open_outages",
            "platform.compile_notification",
            "platform.deliver_notification_channel",
        ]
        assert default_names == [
            "energy.check_parent_gem_link",
            "energy.dispatch_hes_command_chunk",
            "energy.evaluate_disconnect_window",
            "energy.execute_connection_entity_sync",
            "energy.execute_replay",
            "energy.finalize_disconnect_batch",
            "energy.finalize_extraction_job",
            "energy.init_disconnect_batch",
            "energy.plan_disconnect_dispatch",
            "energy.process_disconnect_signals_batch",
            "energy.resolve_and_plan_hes_slices",
            "energy.sync_meter_asset",
            "energy.sync_service_order",
            "energy.sync_work_order",
            "platform.compile_notification",
            "platform.deliver_notification_channel",
        ]
        assert batch_names == [
            "energy.deliver_consolidated_batches_to_mdm",
            "energy.deliver_silver_slice_to_mdm",
        ]
        assert egress_names == [
            "energy.dispatch_hes_command_chunk",
            "energy.dispatch_hes_extract_slice",
        ]
    finally:
        await deps.aclose()


class _FakeBatchConsumer:
    def __init__(
        self,
        outcomes: list[Result[int, DomainError]],
        *,
        healthy: bool = True,
        on_drained: Callable[[], None] | None = None,
    ) -> None:
        self._outcomes = list(outcomes)
        self._healthy = healthy
        self._on_drained = on_drained
        self.consume_calls = 0

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def health_check(self) -> bool:
        return self._healthy

    async def consume_once(self) -> Result[int, DomainError]:
        self.consume_calls += 1
        if self._outcomes:
            res = self._outcomes.pop(0)
            if not self._outcomes and self._on_drained is not None:
                self._on_drained()
            return res
        if self._on_drained is not None:
            self._on_drained()
        return Result.ok(0)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_stream_consumer_loop_drains_batches_until_shutdown() -> None:
    shutdown = asyncio.Event()
    fatal: list[BaseException] = []
    consumer = _FakeBatchConsumer(
        [Result.ok(10), Result.ok(5)],
        on_drained=shutdown.set,
    )

    async def _on_fatal(exc: BaseException) -> None:
        fatal.append(exc)
        shutdown.set()

    await run_stream_consumer_loop(
        consumer,
        trigger_name="outage_telemetry",
        topic="energy.outages.realtime",
        group_id="test-group",
        shutdown_event=shutdown,
        on_fatal_error=_on_fatal,
        initial_backoff_seconds=0.001,
        max_backoff_seconds=0.005,
    )
    assert consumer.consume_calls == 2
    assert fatal == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_stream_consumer_loop_recovers_after_transient_error() -> None:
    shutdown = asyncio.Event()
    fatal: list[BaseException] = []
    consumer = _FakeBatchConsumer(
        [
            Result.fail(
                ValidationError(
                    code="KAFKA_CONSUME_FAILED",
                    message="transient broker hiccup",
                )
            ),
            Result.ok(3),
        ],
        on_drained=shutdown.set,
    )

    async def _on_fatal(exc: BaseException) -> None:
        fatal.append(exc)
        shutdown.set()

    await run_stream_consumer_loop(
        consumer,
        trigger_name="outage_telemetry",
        topic="energy.outages.realtime",
        group_id="test-group",
        shutdown_event=shutdown,
        on_fatal_error=_on_fatal,
        initial_backoff_seconds=0.001,
        max_backoff_seconds=0.005,
    )
    assert consumer.consume_calls == 2
    assert fatal == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_stream_consumer_loop_signals_fatal_error_when_unhealthy() -> None:
    shutdown = asyncio.Event()
    fatal: list[BaseException] = []
    consumer = _FakeBatchConsumer([], healthy=False)

    async def _on_fatal(exc: BaseException) -> None:
        fatal.append(exc)
        shutdown.set()

    await run_stream_consumer_loop(
        consumer,
        trigger_name="outage_telemetry",
        topic="energy.outages.realtime",
        group_id="test-group",
        shutdown_event=shutdown,
        on_fatal_error=_on_fatal,
    )
    assert consumer.consume_calls == 0
    assert len(fatal) == 1
    assert isinstance(fatal[0], RuntimeError)


@pytest.mark.unit
def test_worker_runner_identity_role_and_stream_spec_resolution() -> None:
    id1 = worker_runner._unique_process_identity("cell-default")
    id2 = worker_runner._unique_process_identity("cell-default")
    assert id1.startswith("cell-default-")
    assert id1 != id2

    egress_opts = parse_worker_cli_args(["temporal", "--egress", "sap-isu"], environ={})
    assert worker_runner._resolve_temporal_role_name(egress_opts) == "egress.sap-isu"
    tier_opts = parse_worker_cli_args(["temporal", "--tier", "critical"], environ={})
    assert worker_runner._resolve_temporal_role_name(tier_opts) == "tier-critical"

    all_stream_opts = parse_worker_cli_args(["stream"], environ={})
    with pytest.raises(ValueError, match="No @stream_trigger workflows"):
        worker_runner._resolve_stream_specs(all_stream_opts)
    resolved_all = worker_runner._resolve_stream_specs(
        all_stream_opts, enabled_solutions=("energy",)
    )
    assert len(resolved_all) >= 1

    named_opts = parse_worker_cli_args(
        ["stream", "--trigger", OUTAGE_TELEMETRY_TRIGGER_NAME], environ={}
    )
    resolved_named = worker_runner._resolve_stream_specs(named_opts, enabled_solutions=("energy",))
    assert len(resolved_named) == 1
    assert resolved_named[0][0].trigger_name == OUTAGE_TELEMETRY_TRIGGER_NAME

    bad_opts = parse_worker_cli_args(["stream", "--trigger", "nonexistent_trigger"], environ={})
    with pytest.raises(ValueError, match="Unknown stream trigger"):
        worker_runner._resolve_stream_specs(bad_opts, enabled_solutions=("energy",))


@pytest.mark.unit
def test_build_kafka_security_config_parses_sasl_and_ssl_fields() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    cfg = build_kafka_security_config(
        settings,
        environ={
            "INTEGRENA_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "INTEGRENA_KAFKA_SASL_MECHANISM": "SCRAM-SHA-256",
            "INTEGRENA_KAFKA_SASL_USERNAME": "svc-stream",
            "INTEGRENA_KAFKA_SASL_PASSWORD": "secret-pass",
        },
    )
    assert cfg.protocol is KafkaSecurityProtocol.SASL_SSL
    assert cfg.sasl_mechanism is KafkaSaslMechanism.SCRAM_SHA_256
    assert cfg.sasl_username == "svc-stream"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_dependencies_discover_egress_slugs_returns_valid_active_hes_only() -> None:
    now = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://egress-discover-test",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        stub_conns = (
            ConnectionSpec(
                id="ig_con_hes_ok",
                slug="lg-hes",
                name="Landis+Gyr",
                category=ConnectionCategory.HES,
                vendor="landis_gyr",
                protocol=ConnectionProtocol.REST,
                endpoint_url="http://127.0.0.1:9101",
                auth_type=ConnectionAuthType.NONE,
                status=ConnectionStatus.ACTIVE,
                created_at_utc=now,
                updated_at_utc=now,
            ),
            ConnectionSpec(
                id="ig_con_hes_bad",
                slug="bad-hes",
                name="Bad Vendor",
                category=ConnectionCategory.HES,
                vendor="bad vendor!!",
                protocol=ConnectionProtocol.REST,
                endpoint_url="http://127.0.0.1:9102",
                auth_type=ConnectionAuthType.NONE,
                status=ConnectionStatus.ACTIVE,
                created_at_utc=now,
                updated_at_utc=now,
            ),
            ConnectionSpec(
                id="ig_con_mdm_skip",
                slug="oracle-mdm",
                name="Oracle MDM",
                category=ConnectionCategory.MDM,
                vendor="oracle_mdm",
                protocol=ConnectionProtocol.REST,
                endpoint_url="http://127.0.0.1:9103",
                auth_type=ConnectionAuthType.NONE,
                status=ConnectionStatus.ACTIVE,
                created_at_utc=now,
                updated_at_utc=now,
            ),
        )
        deps.connection_repo = cast(
            "DatabaseProviderConnectionRepository",
            _StubConnectionRepo(stub_conns),
        )
        slugs = await deps.discover_egress_slugs()
        assert slugs == ("landis_gyr",)
    finally:
        await deps.aclose()


@pytest.mark.unit
def test_validate_worker_startup_config_rejects_invalid_kafka_security_protocol() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    with pytest.raises(ValueError, match="BOGUS_PROTO"):
        validate_worker_startup_config(
            settings,
            environ={"INTEGRENA_KAFKA_SECURITY_PROTOCOL": "BOGUS_PROTO"},
        )


class _StubWorkerPlugin(WorkerSolutionPlugin):
    def __init__(
        self,
        plugin_name: str,
        *,
        static_egress_slugs: tuple[str, ...] = (),
        egress_rate_limits: Mapping[str, float] | None = None,
        close_log: list[str] | None = None,
        close_exc: BaseException | None = None,
        fail_build: bool = False,
    ) -> None:
        self._name = plugin_name
        self._static_egress_slugs = static_egress_slugs
        self._egress_rate_limits = dict(egress_rate_limits or {})
        self._close_log = close_log
        self._close_exc = close_exc
        self._fail_build = fail_build

    @property
    def name(self) -> str:
        return self._name

    def validate_startup_config(
        self,
        settings: RuntimeSettings,
        *,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        _ = (settings, environ)

    def workflow_modules(self) -> tuple[ModuleType, ...]:
        return ()

    def passthrough_modules(self) -> tuple[str, ...]:
        return ()

    def build_worker_bundle(self, context: WorkerPlatformContext) -> WorkerPluginBundle:
        _ = context
        if self._fail_build:
            raise RuntimeError(f"boom in {self._name}")

        async def _close() -> None:
            if self._close_log is not None:
                self._close_log.append(self._name)
            if self._close_exc is not None:
                raise self._close_exc

        return WorkerPluginBundle(
            plugin_name=self._name,
            static_egress_slugs=self._static_egress_slugs,
            egress_rate_limits=MappingProxyType(self._egress_rate_limits),
            close_fn=_close,
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_temporal_workers_all_tier_includes_no_max_rps_hes_excludes_mdm(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "itron": {"endpoint_url": "https://itron.utility.internal/soap"},
                    "landis_gyr": {"base_url": "https://lg.utility.internal", "max_rps": 12},
                },
                "mdm": {
                    "oracle_mdm": {
                        "endpoint_url": "https://mdm.utility.internal/api",
                        "max_rps": 30,
                    }
                },
                "erp": {
                    "sap_isu": {
                        "base_url": "https://sap.utility.internal/api",
                        "max_rps": 8,
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://hes-no-rps-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    recorded = _install_recording_worker_builders(monkeypatch)
    deps = await build_worker_dependencies(settings)
    try:
        assert deps.static_egress_slugs == ("itron", "landis_gyr")
        opts = parse_worker_cli_args(["temporal", "--tier", "all"], environ={})
        _, queues = worker_runner._build_temporal_workers(
            client=cast("Client", object()),
            settings=settings,
            options=opts,
            deps=deps,
        )
        assert queues == ["critical", "default", "batch", "egress.itron", "egress.landis_gyr"]
        assert ("egress.itron", None) in recorded
        assert ("egress.landis_gyr", 12.0) in recorded
        assert all(not q.startswith("egress.oracle_mdm") for q in queues)
        assert all(not q.startswith("egress.sap_isu") for q in queues)
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_closes_prior_bundles_on_partial_init_error() -> None:
    closed: list[str] = []
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://partial-init-test",
        }
    )
    first = _StubWorkerPlugin("first", close_log=closed)
    second = _StubWorkerPlugin("second", fail_build=True)
    with pytest.raises(RuntimeError, match="boom in second"):
        await build_worker_dependencies(settings, plugins=(first, second))
    assert closed == ["first"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_rejects_invalid_plugin_egress_rate_limit() -> None:
    closed: list[str] = []
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://invalid-rps-test",
        }
    )
    bad = _StubWorkerPlugin(
        "bad_rate",
        egress_rate_limits={"itron": -5.0},
        close_log=closed,
    )
    with pytest.raises(ValueError, match="invalid egress rate limit"):
        await build_worker_dependencies(settings, plugins=(bad,))
    assert closed == ["bad_rate"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_dependencies_aclose_completes_platform_cleanup_on_cancelled_bundle() -> None:
    closed: list[str] = []
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://cancel-close-test",
        }
    )
    first = _StubWorkerPlugin("first", close_log=closed)
    cancelling = _StubWorkerPlugin(
        "cancelling",
        close_log=closed,
        close_exc=asyncio.CancelledError(),
    )
    deps = await build_worker_dependencies(settings, plugins=(first, cancelling))
    with pytest.raises(asyncio.CancelledError):
        await deps.aclose()
    assert closed == ["cancelling", "first"]


@pytest.mark.unit
def test_check_config_rejects_empty_batch_tier_in_platform_only_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    monkeypatch.setenv("INTEGRENA_ENABLED_SOLUTIONS", "")
    with pytest.raises(ValueError, match="no registered workflows"):
        worker_main.main(["temporal", "--tier", "batch", "--check-config"])


@pytest.mark.unit
def test_check_config_rejects_egress_worker_in_platform_only_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    monkeypatch.setenv("INTEGRENA_ENABLED_SOLUTIONS", "")
    with pytest.raises(ValueError, match="no enabled solution plugins"):
        worker_main.main(["temporal", "--egress", "itron", "--check-config"])


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_temporal_workers_all_tier_builds_critical_handlers_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    build_calls = 0

    class _CountingCriticalPlugin(_StubWorkerPlugin):
        def build_worker_bundle(self, context: WorkerPlatformContext) -> WorkerPluginBundle:
            _ = context

            def _build_critical(client: Client) -> tuple[object, ...]:
                nonlocal build_calls
                _ = client
                build_calls += 1
                return ()

            return WorkerPluginBundle(
                plugin_name=self._name,
                build_critical_handlers=_build_critical,
            )

    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://critical-once-test",
        }
    )
    _install_recording_worker_builders(monkeypatch)
    deps = await build_worker_dependencies(settings, plugins=(_CountingCriticalPlugin("counting"),))
    try:
        opts = parse_worker_cli_args(["temporal", "--tier", "all"], environ={})
        worker_runner._build_temporal_workers(
            client=cast("Client", object()),
            settings=settings,
            options=opts,
            deps=deps,
        )
        assert build_calls == 1
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_discover_egress_slugs_skips_invalid_dynamic_slug_from_plugin() -> None:
    class _BadDynamicSlugPlugin(_StubWorkerPlugin):
        def build_worker_bundle(self, context: WorkerPlatformContext) -> WorkerPluginBundle:
            _ = context

            async def _discover(_repo: object) -> tuple[str, ...]:
                return ("landis_gyr", "invalid slug!!")

            return WorkerPluginBundle(
                plugin_name=self._name,
                discover_egress_slugs_fn=_discover,
            )

    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://dynamic-slug-skip",
        }
    )
    deps = await build_worker_dependencies(settings, plugins=(_BadDynamicSlugPlugin("bad_dyn"),))
    try:
        assert await deps.discover_egress_slugs() == ("landis_gyr",)
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_dependencies_aclose_completes_lifo_cleanup_on_keyboard_interrupt() -> None:
    closed: list[str] = []
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://kb-interrupt-close",
        }
    )
    first = _StubWorkerPlugin("first", close_log=closed)
    interrupting = _StubWorkerPlugin(
        "interrupting",
        close_log=closed,
        close_exc=KeyboardInterrupt(),
    )
    deps = await build_worker_dependencies(settings, plugins=(first, interrupting))
    with pytest.raises(KeyboardInterrupt):
        await deps.aclose()
    assert closed == ["interrupting", "first"]
