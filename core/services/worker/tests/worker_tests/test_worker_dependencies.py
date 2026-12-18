"""Unit tests for WorkerDependencies assembly, lifecycle teardown, and egress discovery."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pytest

from config import RuntimeSettings
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
    DatabaseProviderConnectionRepository,
)
from energy.entities.models import ConnectionCategory
from energy.workflows.contracts import OUTAGE_TELEMETRY_TRIGGER_NAME
from energy.workflows.gateways.enterprise import (
    ConnectionBackedOmsPublisher,
    resolve_oms_outages_endpoint,
)
from storage.adapters import ObstoreObjectStorage
from worker.catalog import default_cell_stream_triggers
from worker.dependencies import build_worker_dependencies
from worker.runner import run_until_shutdown

from ._worker_test_fakes import (
    _make_stub_worker_module,
    _PassThroughDeliveryExecutor,
    _RecordingHttpClient,
    _sample_outage_record,
    _StubConnectionRepo,
    _StubSecretProvider,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_constructs_valid_adapters() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://worker-test",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        assert isinstance(deps.object_storage, ObstoreObjectStorage)
        assert deps.object_storage.base_uri == "memory://worker-test"
        assert len(deps.module_bundles) == 1
        assert deps.module_bundles[0].module_name == "energy"
        assert len(deps.all_activity_handlers()) >= 9
        trigger_spec = default_cell_stream_triggers(("energy",)).get(OUTAGE_TELEMETRY_TRIGGER_NAME)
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
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://settings-manifest-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        assert len(deps.module_bundles) == 1
        assert deps.module_bundles[0].module_name == "energy"
        assert deps.egress_rate_limits["itron"] == 10.0
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_dependencies_discover_egress_slugs_returns_valid_active_hes_only() -> None:
    now = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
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
@pytest.mark.asyncio
async def test_build_worker_dependencies_closes_prior_bundles_on_partial_init_error() -> None:
    closed: list[str] = []
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://partial-init-test",
        }
    )
    first = _make_stub_worker_module("first", close_log=closed)
    second = _make_stub_worker_module("second", fail_build=True)
    with pytest.raises(RuntimeError, match="boom in second"):
        await build_worker_dependencies(settings, worker_modules=(first, second))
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
    bad = _make_stub_worker_module(
        "bad_rate",
        egress_rate_limits={"itron": -5.0},
        close_log=closed,
    )
    with pytest.raises(ValueError, match="invalid egress rate limit"):
        await build_worker_dependencies(settings, worker_modules=(bad,))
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
    first = _make_stub_worker_module("first", close_log=closed)
    cancelling = _make_stub_worker_module(
        "cancelling",
        close_log=closed,
        close_exc=asyncio.CancelledError(),
    )
    deps = await build_worker_dependencies(settings, worker_modules=(first, cancelling))
    with pytest.raises(asyncio.CancelledError):
        await deps.aclose()
    assert closed == ["cancelling", "first"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_discover_egress_slugs_skips_invalid_dynamic_slug_from_plugin() -> None:
    async def _discover(_repo: object) -> tuple[str, ...]:
        return ("landis_gyr", "invalid slug!!")

    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://dynamic-slug-skip",
        }
    )
    deps = await build_worker_dependencies(
        settings,
        worker_modules=(_make_stub_worker_module("bad_dyn", discover_egress_slugs_fn=_discover),),
    )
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
    first = _make_stub_worker_module("first", close_log=closed)
    interrupting = _make_stub_worker_module(
        "interrupting",
        close_log=closed,
        close_exc=KeyboardInterrupt(),
    )
    deps = await build_worker_dependencies(settings, worker_modules=(first, interrupting))
    with pytest.raises(KeyboardInterrupt):
        await deps.aclose()
    assert closed == ["interrupting", "first"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_backed_oms_publisher_resolves_active_connection_api_key() -> None:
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
