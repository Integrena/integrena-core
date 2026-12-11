"""SRP unit tests for runnable Energy bulkhead worker entrypoints & runtime bootstrap."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncSession
from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.worker import Worker

from config import CellSettings
from connectors.enterprise import OmsHttpPublisher
from database import DatabaseProvider
from energy.activities import StormEscalationActivities
from energy.storm_worker import __main__ as storm_worker_main
from energy.workers import __main__ as workers_main
from energy.workers.pools import (
    build_batch_worker,
    build_critical_worker,
    build_default_worker,
    default_cell_workflow_catalog,
)
from energy.workers.repositories import _run_read, _run_write_result
from energy.workers.runtime import (
    WorkerTierOption,
    build_temporal_connection_config,
    build_worker_dependencies,
    load_connector_registries_from_manifest,
    parse_worker_cli_args,
    resolve_mtls_config_from_dir,
    run_until_shutdown,
)
from pubsub import KafkaSaslMechanism, KafkaSecurityProtocol
from seedwork import ConflictError, DomainError, Result
from temporal import (
    ActivityQueueTarget,
    WorkflowCatalog,
    WorkflowTaskQueue,
    activity_tier,
    collect_activities_for_tier,
    resolve_activity_name,
    workflow_tier,
)


class _StubSession:
    def __init__(self) -> None:
        self.committed = False
        self.rolled_back = False

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True


class _StubProvider:
    def __init__(self, session: _StubSession) -> None:
        self._session = session

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        yield cast("AsyncSession", self._session)


def test_parse_worker_cli_args_reads_env_defaults() -> None:
    opts = parse_worker_cli_args(
        ["--check-config"],
        environ={
            "INTEGRENA_WORKER_TIER": "batch",
            "INTEGRENA_EGRESS_MAX_RPS": "12.5",
            "INTEGRENA_KAFKA_OUTAGE_TOPIC": "custom.outages",
            "INTEGRENA_KAFKA_CONSUMER_GROUP": "custom-group",
            "INTEGRENA_OMS_ENDPOINT_URL": "https://oms.utility.internal/v1/outages",
        },
    )
    assert opts.check_config is True
    assert opts.tier is WorkerTierOption.BATCH
    assert opts.egress_slug is None
    assert opts.max_rps == 12.5
    assert opts.kafka_outage_topic == "custom.outages"
    assert opts.kafka_consumer_group == "custom-group"
    assert opts.oms_endpoint_url == "https://oms.utility.internal/v1/outages"


def test_parse_worker_cli_args_explicit_tier_overrides_ambient_env_egress() -> None:
    opts = parse_worker_cli_args(
        ["--tier", "default"],
        environ={"INTEGRENA_EGRESS_SLUG": "itron"},
    )
    assert opts.tier is WorkerTierOption.DEFAULT
    assert opts.egress_slug is None


def test_parse_worker_cli_args_explicit_egress_overrides_ambient_env_tier() -> None:
    opts = parse_worker_cli_args(
        ["--egress", "ITRON"],
        environ={"INTEGRENA_WORKER_TIER": "batch"},
    )
    assert opts.egress_slug == "itron"
    assert opts.tier is WorkerTierOption.DEFAULT


@pytest.mark.parametrize("blank_slug", ["", "   "])
def test_parse_worker_cli_args_rejects_blank_egress_flag(blank_slug: str) -> None:
    with pytest.raises(ValueError, match="connection_slug"):
        parse_worker_cli_args(["--egress", blank_slug], environ={})


def test_parse_worker_cli_args_rejects_conflicting_env_selection() -> None:
    with pytest.raises(ValueError, match="INTEGRENA_WORKER_TIER and INTEGRENA_EGRESS_SLUG"):
        parse_worker_cli_args(
            [],
            environ={
                "INTEGRENA_WORKER_TIER": "batch",
                "INTEGRENA_EGRESS_SLUG": "itron",
            },
        )


def test_parse_worker_cli_args_rejects_conflicting_cli_flags() -> None:
    with pytest.raises(ValueError, match="Cannot specify both --tier and --egress"):
        parse_worker_cli_args(["--tier", "default", "--egress", "itron"], environ={})


def test_build_temporal_connection_config_defaults_without_tls() -> None:
    settings = CellSettings.from_env({"INTEGRENA_ENV": "local"})
    plain = build_temporal_connection_config(settings, identity="test-worker", environ={})
    assert plain.target_host == settings.temporal_address
    assert plain.namespace == settings.temporal_namespace
    assert plain.identity == "test-worker"
    assert plain.tls is None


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


def test_parse_worker_cli_args_rejects_non_positive_max_rps() -> None:
    with pytest.raises(ValueError, match="max_rps must be a finite number > 0"):
        parse_worker_cli_args(["--egress", "itron", "--max-rps", "0"], environ={})


def test_storm_worker_kafka_config_uses_ssl_in_non_local_env() -> None:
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
    opts = parse_worker_cli_args([], environ={})
    kafka_cfg = storm_worker_main.build_kafka_consumer_config(settings, opts, environ={})
    assert kafka_cfg.security.protocol is KafkaSecurityProtocol.SSL
    assert kafka_cfg.bootstrap_servers == "kafka.internal:9094"


@pytest.mark.asyncio
async def test_storm_worker_requires_oms_endpoint_in_non_local_env() -> None:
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
    opts = parse_worker_cli_args([], environ={})
    with pytest.raises(ValueError, match="INTEGRENA_OMS_ENDPOINT_URL"):
        await storm_worker_main.run_storm_outage_worker(settings, opts)


@pytest.mark.asyncio
async def test_run_read_delegates_with_isolated_session() -> None:
    stub_session = _StubSession()
    provider = cast("DatabaseProvider", _StubProvider(stub_session))

    async def _query(_session: AsyncSession) -> str:
        return "ok"

    assert await _run_read(provider, _query) == "ok"
    assert stub_session.committed is False
    assert stub_session.rolled_back is False


@pytest.mark.asyncio
async def test_run_write_result_commits_on_ok() -> None:
    stub_session = _StubSession()
    provider = cast("DatabaseProvider", _StubProvider(stub_session))

    async def _write(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.ok(42)

    res = await _run_write_result(provider, _write)
    assert res.is_ok and res.unwrap() == 42
    assert stub_session.committed is True
    assert stub_session.rolled_back is False


@pytest.mark.asyncio
async def test_run_write_result_rolls_back_on_err() -> None:
    stub_session = _StubSession()
    provider = cast("DatabaseProvider", _StubProvider(stub_session))

    async def _write(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.fail(
            ConflictError(
                code="CONFLICT",
                message="duplicate",
                remediation_hint="retry",
            )
        )

    res = await _run_write_result(provider, _write)
    assert res.is_err
    assert stub_session.committed is False
    assert stub_session.rolled_back is True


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
    finally:
        await deps.aclose()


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


def test_storm_worker_check_config_returns_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    assert storm_worker_main.main(["--check-config"]) == 0


@pytest.mark.parametrize(
    "cli_args",
    [
        ["--tier", "all", "--check-config"],
        ["--tier", "critical", "--check-config"],
        ["--tier", "default", "--check-config"],
        ["--tier", "batch", "--check-config"],
        ["--egress", "itron", "--max-rps", "10", "--check-config"],
    ],
)
def test_unified_worker_check_config_returns_zero(
    monkeypatch: pytest.MonkeyPatch,
    cli_args: list[str],
) -> None:
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    assert workers_main.main(cli_args) == 0


def test_storm_worker_builds_sasl_ssl_security_config() -> None:
    settings = CellSettings.from_env({"INTEGRENA_ENV": "local"})
    sec = storm_worker_main.build_kafka_security_config(
        settings,
        environ={
            "INTEGRENA_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "INTEGRENA_KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
            "INTEGRENA_KAFKA_SASL_USERNAME": "storm-user",
            "INTEGRENA_KAFKA_SASL_PASSWORD": "storm-password",
            "INTEGRENA_KAFKA_CA_FILE": "/etc/ssl/certs/ca.crt",
        },
    )
    assert sec.protocol is KafkaSecurityProtocol.SASL_SSL
    assert sec.sasl_mechanism is KafkaSaslMechanism.SCRAM_SHA_512
    assert sec.ca_file == "/etc/ssl/certs/ca.crt"
    dlq_cfg = storm_worker_main.build_kafka_dlq_producer_config(settings, sec)
    assert dlq_cfg.security is sec


def test_resolve_mtls_config_from_dir_loads_complete_bundle(tmp_path: Path) -> None:
    (tmp_path / "client.crt").write_text("CERT", encoding="utf-8")
    (tmp_path / "client.key").write_text("KEY", encoding="utf-8")
    (tmp_path / "ca.crt").write_text("CA", encoding="utf-8")
    cfg = resolve_mtls_config_from_dir(tmp_path)
    assert cfg is not None
    assert cfg.client_cert_path == str(tmp_path / "client.crt")
    assert cfg.client_key_path == str(tmp_path / "client.key")
    assert cfg.ca_bundle_path == str(tmp_path / "ca.crt")


def test_resolve_mtls_config_from_dir_rejects_partial_bundle(tmp_path: Path) -> None:
    (tmp_path / "client.crt").write_text("CERT", encoding="utf-8")
    with pytest.raises(ValueError, match="Incomplete mTLS bundle"):
        resolve_mtls_config_from_dir(tmp_path)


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


def test_check_config_rejects_incomplete_mtls_bundle(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    (tmp_path / "client.crt").write_text("CERT", encoding="utf-8")
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    monkeypatch.setenv("INTEGRENA_MTLS_DIR", str(tmp_path))
    with pytest.raises(ValueError, match="Incomplete mTLS bundle"):
        workers_main.main(["--tier", "default", "--check-config"])


def test_check_config_rejects_malformed_connector_manifest(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    bad_manifest = tmp_path / "connectors.json"
    bad_manifest.write_text("{not-json", encoding="utf-8")
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    monkeypatch.setenv("INTEGRENA_CONNECTORS_MANIFEST_PATH", str(bad_manifest))
    with pytest.raises(json.JSONDecodeError):
        workers_main.main(["--tier", "batch", "--check-config"])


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

    monkeypatch.setattr(workers_main, "build_critical_worker", _record_critical)
    monkeypatch.setattr(workers_main, "build_default_worker", _record_default)
    monkeypatch.setattr(workers_main, "build_batch_worker", _record_batch)
    monkeypatch.setattr(workers_main, "build_egress_worker", _record_egress)
    return recorded


@pytest.mark.asyncio
async def test_build_workers_for_all_tier_registers_all_queues(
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
        opts = parse_worker_cli_args(["--tier", "all"], environ={})
        workers, queues = workers_main._build_workers_for_options(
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


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tier_arg", "expected_queue"),
    [
        ("critical", "critical"),
        ("default", "default"),
        ("batch", "batch"),
    ],
)
async def test_build_workers_for_single_tier_isolates_queue(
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
        opts = parse_worker_cli_args(["--tier", tier_arg], environ={})
        workers, queues = workers_main._build_workers_for_options(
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


@pytest.mark.asyncio
async def test_build_workers_for_egress_cli_max_rps_overrides_manifest(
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
        opts_manifest = parse_worker_cli_args(["--egress", "itron"], environ={})
        _, queues_manifest = workers_main._build_workers_for_options(
            client=cast("Client", object()),
            settings=settings,
            options=opts_manifest,
            deps=deps,
        )
        opts_override = parse_worker_cli_args(["--egress", "itron", "--max-rps", "42"], environ={})
        _, queues_override = workers_main._build_workers_for_options(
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
def test_default_cell_workflow_catalog_discovers_all_10_tiered_workflows() -> None:
    catalog = default_cell_workflow_catalog()
    names = catalog.workflow_type_names()
    assert len(catalog.all_workflows()) == 10
    assert {names[wf] for wf in catalog.workflows_for_tier(WorkflowTaskQueue.CRITICAL)} == {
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
@pytest.mark.asyncio
async def test_collect_activities_for_energy_handlers_isolates_all_4_queue_targets() -> None:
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
        # Verify real build_critical_worker composition succeeds when storm escalation + notification handlers are combined
        storm_acts = StormEscalationActivities(
            outage_repo=deps.outage_repo,
            oms_publisher=OmsHttpPublisher(
                endpoint_url="http://localhost:9100/oms",
                http_client=deps.http_client,
                delivery_executor=deps.delivery_executor,
            ),
        )
        combined_critical = collect_activities_for_tier(
            (storm_acts, deps.notification_activities),
            ActivityQueueTarget.CRITICAL,
        )
        default_cell_workflow_catalog().validate_activities_for_tier(
            WorkflowTaskQueue.CRITICAL,
            combined_critical,
        )
        assert [resolve_activity_name(fn) for fn in combined_critical] == [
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


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_critical_worker_rejects_empty_activity_handlers() -> None:
    with pytest.raises(ValueError, match=r"energy\.sweep_overdue_open_outages"):
        build_critical_worker(client=cast("Client", object()), activity_handlers=())


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_default_worker_rejects_missing_gem_crosswalk_activity() -> None:
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://missing-gem-guard-test",
        }
    )
    deps = build_worker_dependencies(settings)
    try:
        without_gem = tuple(h for h in deps.all_activity_handlers() if h is not deps.gem_activities)
        with pytest.raises(ValueError, match=r"energy\.check_parent_gem_link"):
            build_default_worker(
                client=cast("Client", object()),
                activity_handlers=without_gem,
            )
    finally:
        await deps.aclose()


@workflow_tier(
    WorkflowTaskQueue.BATCH,
    required_activities=("custom.batch_export",),
)
@workflow.defn(name="custom.BatchExportWorkflow")
class _CustomBatchExportWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@workflow_tier(WorkflowTaskQueue.CRITICAL)
@workflow.defn(name="custom.WrongTierWorkflow")
class _WrongTierWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@pytest.mark.unit
def test_build_batch_worker_validates_extra_workflow_required_activities() -> None:
    with pytest.raises(ValueError, match=r"custom\.batch_export"):
        build_batch_worker(
            client=cast("Client", object()),
            workflow_catalog=WorkflowCatalog.from_workflows(()),
            extra_workflows=(_CustomBatchExportWorkflow,),
        )


@pytest.mark.unit
def test_build_batch_worker_rejects_wrong_tier_extra_workflow() -> None:
    with pytest.raises(ValueError, match="declares tier 'critical'"):
        build_batch_worker(
            client=cast("Client", object()),
            workflow_catalog=WorkflowCatalog.from_workflows(()),
            extra_workflows=(_WrongTierWorkflow,),
        )


@pytest.mark.unit
def test_build_batch_worker_rejects_wrong_tier_extra_activity() -> None:
    @activity_tier(ActivityQueueTarget.EGRESS)
    @activity.defn(name="custom.egress_only")
    async def _egress_only() -> str:
        return "ok"

    with pytest.raises(ValueError, match="declares target 'egress'"):
        build_batch_worker(
            client=cast("Client", object()),
            workflow_catalog=WorkflowCatalog.from_workflows(()),
            extra_activities=(_egress_only,),
        )


@pytest.mark.unit
def test_build_batch_worker_rejects_duplicate_extra_activity() -> None:
    @activity_tier(ActivityQueueTarget.BATCH)
    @activity.defn(name="custom.dup_batch_act")
    async def _dup_batch_act() -> str:
        return "ok"

    with pytest.raises(ValueError, match="Duplicate Temporal activity name"):
        build_batch_worker(
            client=cast("Client", object()),
            workflow_catalog=WorkflowCatalog.from_workflows(()),
            extra_activities=(_dup_batch_act, _dup_batch_act),
        )
