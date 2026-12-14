"""Unit tests for the standalone apps/worker composition root, CLI runner, and catalogs."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pytest
from temporalio.client import Client, WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.worker import Worker

from config import CellSettings
from connectors.enterprise import OmsHttpPublisher
from energy.activities import OutageBatchActivities, OutageEscalationActivities
from energy.contracts import DEFAULT_OUTAGE_CONSUMER_GROUP, OUTAGE_TELEMETRY_TRIGGER_NAME
from pubsub import (
    BatchDisposition,
    ConsumerVerdict,
    KafkaSaslMechanism,
    KafkaSecurityProtocol,
    ReceivedMessage,
)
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
    build_temporal_connection_config,
    build_worker_dependencies,
    load_connector_registries_from_manifest,
    resolve_mtls_config_from_dir,
)
from worker.runner import (
    WorkerMode,
    WorkerTierOption,
    build_kafka_security_config,
    parse_worker_cli_args,
    run_stream_worker,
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
            "INTEGRENA_OMS_ENDPOINT_URL": "https://oms.utility.internal/v1/outages",
        },
    )
    assert opts.mode is WorkerMode.TEMPORAL
    assert opts.check_config is True
    assert opts.tier is WorkerTierOption.BATCH
    assert opts.egress_slug is None
    assert opts.max_rps == 12.5
    assert opts.oms_endpoint_url == "https://oms.utility.internal/v1/outages"


@pytest.mark.unit
def test_parse_stream_cli_args_reads_env_defaults() -> None:
    opts = parse_worker_cli_args(
        ["stream", "--check-config"],
        environ={
            "INTEGRENA_STREAM_TRIGGER": "outage_telemetry",
            "INTEGRENA_STREAM_TOPIC": "custom.outages",
            "INTEGRENA_STREAM_CONSUMER_GROUP": "custom-group",
            "INTEGRENA_OMS_ENDPOINT_URL": "https://oms.utility.internal/v1/outages",
        },
    )
    assert opts.mode is WorkerMode.STREAM
    assert opts.check_config is True
    assert opts.stream_trigger == "outage_telemetry"
    assert opts.stream_topic == "custom.outages"
    assert opts.stream_consumer_group == "custom-group"
    assert opts.oms_endpoint_url == "https://oms.utility.internal/v1/outages"
    assert opts.enable_critical_worker is True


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
    settings = CellSettings.from_env({"INTEGRENA_ENV": "local"})
    plain = build_temporal_connection_config(settings, identity="test-worker", environ={})
    assert plain.target_host == settings.temporal_address
    assert plain.namespace == settings.temporal_namespace
    assert plain.identity == "test-worker"
    assert plain.tls is None


@pytest.mark.unit
def test_build_temporal_connection_config_loads_mtls_env_paths() -> None:
    settings = CellSettings.from_env({"INTEGRENA_ENV": "local"})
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
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "prod",
            "INTEGRENA_UTILITY_ID": "acme-power",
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
    settings = CellSettings.from_env({"INTEGRENA_ENV": "local"})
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


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_worker_requires_oms_endpoint_in_non_local_env() -> None:
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "prod",
            "INTEGRENA_UTILITY_ID": "acme-power",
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
    opts = parse_worker_cli_args(["stream", "--trigger", "outage_telemetry"], environ={})
    with pytest.raises(ValueError, match="INTEGRENA_OMS_ENDPOINT_URL"):
        await run_stream_worker(settings, opts)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_constructs_valid_adapters() -> None:
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://worker-test",
        }
    )
    deps = build_worker_dependencies(settings)
    try:
        assert deps.object_storage.base_uri == "memory://worker-test"
        assert deps.mdm_activities is not None
        assert deps.gem_activities is not None
        trigger_spec = default_cell_workflow_catalog().stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
        assert trigger_spec is not None
        assert trigger_spec.workflow_type_name == "energy.OutageBatchWorkflow"
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_until_shutdown_exits_when_runner_completes() -> None:
    settings = CellSettings.from_env({"INTEGRENA_ENV": "local"})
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
@pytest.mark.asyncio
async def test_load_connector_registries_from_manifest_wires_all_systems(tmp_path: Path) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "landis_gyr": {"base_url": "https://lg.utility.internal"},
                    "itron": {"endpoint_url": "https://itron.utility.internal/soap"},
                    "zonos": {"base_url": "https://zonos.utility.internal"},
                    "siemens": {"base_url": "https://siemens.utility.internal"},
                    "sensus": {"base_url": "https://sensus.utility.internal"},
                },
                "mdm": {
                    "oracle_mdm": {"endpoint_url": "https://mdm.utility.internal/ingest"},
                    "itron_ee": {"endpoint_url": "https://iee.utility.internal/soap"},
                },
                "erp": {
                    "sap_isu": {"base_url": "https://sap.utility.internal/odata"},
                },
            }
        ),
        encoding="utf-8",
    )
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://manifest-test",
        }
    )
    deps = build_worker_dependencies(
        settings,
        environ={"INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file)},
    )
    try:
        for vendor in ("landis_gyr", "itron", "zonos", "siemens", "sensus"):
            assert deps.hes_registry.resolve(vendor).is_ok
        for mdm in ("oracle_mdm", "itron_ee"):
            assert deps.mdm_registry.resolve(mdm).is_ok
        assert deps.erp_registry.resolve("sap_isu").is_ok
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_load_connector_registries_rejects_unknown_hes_vendor(tmp_path: Path) -> None:
    manifest_file = tmp_path / "bad.json"
    manifest_file.write_text(
        json.dumps({"hes": {"unknown_vendor": {"base_url": "https://x.internal"}}}),
        encoding="utf-8",
    )
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://manifest-bad",
        }
    )
    deps = build_worker_dependencies(settings)
    try:
        with pytest.raises(ValueError, match="Unsupported HES vendor"):
            load_connector_registries_from_manifest(
                manifest_file,
                http_client=deps.http_client,
                soap_client=deps.soap_client,
                claim_check_router=deps.claim_check_router,
                delivery_executor=deps.delivery_executor,
                gem_repo=deps.gem_repo,
            )
    finally:
        await deps.aclose()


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
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://settings-manifest-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    deps = build_worker_dependencies(settings)
    try:
        assert deps.hes_registry.resolve("itron").is_ok
        assert deps.egress_rate_limits["itron"] == 10.0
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
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://tier-all-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    recorded = _install_recording_worker_builders(monkeypatch)
    deps = build_worker_dependencies(settings)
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
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://single-tier-test",
        }
    )
    recorded = _install_recording_worker_builders(monkeypatch)
    deps = build_worker_dependencies(settings)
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
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://egress-override-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    recorded = _install_recording_worker_builders(monkeypatch)
    deps = build_worker_dependencies(settings)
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
def test_default_cell_workflow_catalog_discovers_all_11_tiered_workflows() -> None:
    catalog = default_cell_workflow_catalog()
    names = catalog.workflow_type_names()
    assert len(catalog.all_workflows()) == 11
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
        "energy.ReplayWorkflow",
        "energy.ServiceOrderSyncWorkflow",
        "energy.WorkOrderSyncWorkflow",
        "platform.NotificationDispatchWorkflow",
    }
    assert catalog.workflows_for_tier(WorkflowTaskQueue.BATCH) == ()


@pytest.mark.unit
def test_default_cell_workflow_catalog_discovers_outage_stream_trigger() -> None:
    catalog = default_cell_workflow_catalog()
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
            partition=0,
            offset=i,
            key=f"M-{i}",
            payload_bytes=b'{"x":1}' * 50,
            headers={},
            timestamp_utc=now,
            message_id=f"id-{i}",
        )
        for i in range(count)
    ]


@pytest.mark.unit
def test_build_stream_batch_chunks_splits_by_wire_byte_budget() -> None:
    spec = default_cell_workflow_catalog().stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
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
    spec = default_cell_workflow_catalog().stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    msgs = _sample_stream_messages(2)
    dispatched: list[StreamBatchWorkflowInput] = []

    async def _dispatch_ok(inp: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        dispatched.append(inp)
        return StreamBatchWorkflowOutcome(
            received_count=len(inp.messages),
            processed_count=len(inp.messages) - 1,
            rejected_coordinates=(
                StreamMessageCoordinateDto(
                    partition=inp.messages[0].partition,
                    offset=inp.messages[0].offset,
                ),
            ),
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
    spec = default_cell_workflow_catalog().stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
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
    spec = default_cell_workflow_catalog().stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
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
        partition=0,
        offset=99,
        key="M-BIG",
        payload_bytes=b"x" * 1_200_000,
        headers={},
        timestamp_utc=datetime(2026, 6, 1, 10, 0, tzinfo=UTC),
        message_id="id-big",
    )
    mixed_disp = await bridge.handle_batch([oversized_msg, msgs[1]])
    assert mixed_disp.verdict_for(oversized_msg) is ConsumerVerdict.REJECT
    assert mixed_disp.verdict_for(msgs[1]) is ConsumerVerdict.ACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_temporal_stream_bridge_rejects_non_retryable_workflow_failure() -> None:
    spec = default_cell_workflow_catalog().stream_trigger(OUTAGE_TELEMETRY_TRIGGER_NAME)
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
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://tier-activity-collect-test",
        }
    )
    deps = build_worker_dependencies(settings)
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
        oms_pub = OmsHttpPublisher(
            endpoint_url="http://localhost:9100/oms",
            http_client=deps.http_client,
            delivery_executor=deps.delivery_executor,
        )
        escalation_acts = OutageEscalationActivities(
            outage_repo=deps.outage_repo,
            oms_publisher=oms_pub,
        )
        outage_batch_acts = OutageBatchActivities(
            meter_asset_repo=deps.meter_asset_repo,
            outage_repo=deps.outage_repo,
            oms_publisher=oms_pub,
        )
        combined_critical = collect_activities_for_tier(
            (escalation_acts, outage_batch_acts, deps.notification_activities),
            ActivityQueueTarget.CRITICAL,
        )
        default_cell_workflow_catalog().validate_activities_for_tier(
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
            "energy.execute_connection_entity_sync",
            "energy.execute_replay",
            "energy.finalize_extraction_job",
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
        assert egress_names == ["energy.dispatch_hes_extract_slice"]
    finally:
        await deps.aclose()
