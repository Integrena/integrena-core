"""Unit tests for worker CLI flag parsing, config validation, and identity generation."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from config import RuntimeSettings
from energy.workflows.contracts import OUTAGE_TELEMETRY_TRIGGER_NAME
from http_client import resolve_mtls_config_from_dir
from pubsub import KafkaSaslMechanism, KafkaSecurityProtocol
from worker import __main__ as worker_main
from worker._identity import unique_runtime_identity
from worker.dependencies import (
    build_kafka_security_config,
    build_temporal_connection_config,
    validate_worker_startup_config,
)
from worker.runner import (
    WorkerMode,
    WorkerTierOption,
    _resolve_stream_specs,
    _resolve_temporal_role_name,
    parse_worker_cli_args,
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
def test_worker_entrypoint_check_config_returns_zero(cli_args: list[str]) -> None:
    rc = worker_main.main(
        cli_args,
        environ={"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"},
    )
    assert rc == 0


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
def test_check_config_rejects_incomplete_mtls_bundle(tmp_path: Path) -> None:
    (tmp_path / "client.crt").write_text("CERT", encoding="utf-8")
    with pytest.raises(ValueError, match="Incomplete mTLS bundle"):
        worker_main.main(
            ["temporal", "--tier", "default", "--check-config"],
            environ={"INTEGRENA_ENV": "local", "INTEGRENA_MTLS_DIR": str(tmp_path)},
        )


@pytest.mark.unit
def test_check_config_rejects_malformed_connector_manifest(tmp_path: Path) -> None:
    bad_manifest = tmp_path / "connectors.json"
    bad_manifest.write_text("{not-json", encoding="utf-8")
    with pytest.raises(json.JSONDecodeError):
        worker_main.main(
            ["temporal", "--tier", "batch", "--check-config"],
            environ={
                "INTEGRENA_ENV": "local",
                "INTEGRENA_ENABLED_MODULES": "energy",
                "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(bad_manifest),
            },
        )


@pytest.mark.unit
def test_check_config_rejects_empty_batch_tier_in_platform_only_mode() -> None:
    with pytest.raises(ValueError, match="no registered workflows"):
        worker_main.main(
            ["temporal", "--tier", "batch", "--check-config"],
            environ={"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": ""},
        )


@pytest.mark.unit
def test_check_config_rejects_egress_worker_in_platform_only_mode() -> None:
    with pytest.raises(ValueError, match="no enabled modules"):
        worker_main.main(
            ["temporal", "--egress", "itron", "--check-config"],
            environ={"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": ""},
        )


@pytest.mark.unit
def test_worker_runner_identity_role_stream_spec_resolution() -> None:
    id1 = unique_runtime_identity("cell-default")
    id2 = unique_runtime_identity("cell-default")
    assert id1.startswith("cell-default-")
    assert id1 != id2

    egress_opts = parse_worker_cli_args(["temporal", "--egress", "sap-isu"], environ={})
    assert _resolve_temporal_role_name(egress_opts) == "egress.sap-isu"
    tier_opts = parse_worker_cli_args(["temporal", "--tier", "critical"], environ={})
    assert _resolve_temporal_role_name(tier_opts) == "tier-critical"

    all_stream_opts = parse_worker_cli_args(["stream"], environ={})
    with pytest.raises(ValueError, match="No stream triggers are registered"):
        _resolve_stream_specs(all_stream_opts)
    resolved_all = _resolve_stream_specs(all_stream_opts, enabled_modules=("energy",))
    assert len(resolved_all) >= 1

    named_opts = parse_worker_cli_args(
        ["stream", "--trigger", OUTAGE_TELEMETRY_TRIGGER_NAME], environ={}
    )
    resolved_named = _resolve_stream_specs(named_opts, enabled_modules=("energy",))
    assert len(resolved_named) == 1
    assert resolved_named[0][0].trigger_name == OUTAGE_TELEMETRY_TRIGGER_NAME

    bad_opts = parse_worker_cli_args(["stream", "--trigger", "nonexistent_trigger"], environ={})
    with pytest.raises(ValueError, match="Unknown stream trigger"):
        _resolve_stream_specs(bad_opts, enabled_modules=("energy",))


@pytest.mark.unit
def test_build_kafka_security_config_parses_sasl_ssl_fields() -> None:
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
def test_validate_worker_startup_config_rejects_invalid_kafka_security_protocol() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    with pytest.raises(ValueError, match="BOGUS_PROTO"):
        validate_worker_startup_config(
            settings,
            environ={"INTEGRENA_KAFKA_SECURITY_PROTOCOL": "BOGUS_PROTO"},
        )
