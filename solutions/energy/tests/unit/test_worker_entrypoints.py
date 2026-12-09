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

from canonical import DomainError, Result
from config import CellSettings
from database import DatabaseProvider
from energy.storm_worker import __main__ as storm_worker_main
from energy.workers import ami_bulk, command_erp, hes_vendor
from energy.workers.repositories import _run_read, _run_write_result
from energy.workers.runtime import (
    build_worker_dependencies,
    load_connector_registries_from_manifest,
    parse_worker_cli_args,
    resolve_mtls_config_from_dir,
    run_until_shutdown,
)
from pubsub import KafkaSaslMechanism, KafkaSecurityProtocol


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
            "INTEGRENA_HES_VENDOR": "ITRON",
            "INTEGRENA_HES_MAX_RPS": "12.5",
            "INTEGRENA_KAFKA_OUTAGE_TOPIC": "custom.outages",
            "INTEGRENA_KAFKA_CONSUMER_GROUP": "custom-group",
            "INTEGRENA_OMS_ENDPOINT_URL": "https://oms.utility.internal/v1/outages",
        },
    )
    assert opts.check_config is True
    assert opts.vendor == "itron"
    assert opts.max_rps == 12.5
    assert opts.kafka_outage_topic == "custom.outages"
    assert opts.kafka_consumer_group == "custom-group"
    assert opts.oms_endpoint_url == "https://oms.utility.internal/v1/outages"


def test_parse_worker_cli_args_requires_vendor_for_hes_pool() -> None:
    with pytest.raises(ValueError, match="HES vendor is required"):
        parse_worker_cli_args([], require_vendor=True, environ={})


def test_parse_worker_cli_args_rejects_non_positive_max_rps() -> None:
    with pytest.raises(ValueError, match="max_rps must be > 0"):
        parse_worker_cli_args(["--vendor", "itron", "--max-rps", "0"], environ={})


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
            DomainError(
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


def test_ami_bulk_worker_check_config_returns_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    assert ami_bulk.main(["--check-config"]) == 0


def test_command_erp_worker_check_config_returns_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    assert command_erp.main(["--check-config"]) == 0


def test_hes_vendor_worker_check_config_returns_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    assert hes_vendor.main(["--vendor", "itron", "--max-rps", "10", "--check-config"]) == 0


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
        command_erp.main(["--check-config"])


def test_check_config_rejects_malformed_connector_manifest(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    bad_manifest = tmp_path / "connectors.json"
    bad_manifest.write_text("{not-json", encoding="utf-8")
    monkeypatch.setenv("INTEGRENA_ENV", "local")
    monkeypatch.setenv("INTEGRENA_CONNECTORS_MANIFEST_PATH", str(bad_manifest))
    with pytest.raises(json.JSONDecodeError):
        ami_bulk.main(["--check-config"])
