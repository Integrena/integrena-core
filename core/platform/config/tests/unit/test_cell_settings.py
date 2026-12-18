"""Unit tests for fail-closed RuntimeSettings environment loading."""

from __future__ import annotations

import pytest

from config import RuntimeEnvironment, RuntimeSettings, TenancyMode


def test_cell_settings_loads_local_defaults_in_local_env() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    assert settings.env is RuntimeEnvironment.LOCAL
    assert settings.tenancy_mode is TenancyMode.DEDICATED
    assert settings.instance_id == "reference-sandbox"
    assert settings.clickhouse_enabled is False
    assert settings.object_store_access_key == "rustfsadmin"
    assert settings.object_store_secret_key == "rustfsadmin"


def test_cell_settings_rejects_unsupported_env() -> None:
    with pytest.raises(ValueError, match="Unsupported INTEGRENA_ENV"):
        RuntimeSettings.from_env({"INTEGRENA_ENV": "staging"})


def test_cell_settings_fails_closed_when_prod_missing_required_vars() -> None:
    with pytest.raises(ValueError, match="INTEGRENA_INSTANCE_ID"):
        RuntimeSettings.from_env({"INTEGRENA_ENV": "prod"})


def test_cell_settings_requires_clickhouse_url_when_enabled_in_prod() -> None:
    with pytest.raises(ValueError, match="INTEGRENA_CLICKHOUSE_URL"):
        RuntimeSettings.from_env(
            {
                "INTEGRENA_ENV": "prod",
                "INTEGRENA_CLICKHOUSE_ENABLED": "true",
            }
        )


def test_cell_settings_loads_explicit_prod_configuration() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "prod",
            "INTEGRENA_INSTANCE_ID": "acme-power",
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://app@pg.internal:5432/integrena",
            "INTEGRENA_TEMPORAL_ADDRESS": "temporal.internal:7233",
            "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS": "kafka.internal:9092",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "https://rustfs.internal:9000",
            "INTEGRENA_OBJECT_STORE_BUCKET": "acme-integrena-prod",
            "INTEGRENA_ICEBERG_REST_URI": "http://polaris.internal:8181/api/catalog",
            "INTEGRENA_CLICKHOUSE_ENABLED": "true",
            "INTEGRENA_CLICKHOUSE_URL": "http://clickhouse.internal:8123",
            "INTEGRENA_OIDC_ISSUER_URL": "https://login.microsoftonline.com/tenant/v2.0",
            "INTEGRENA_OIDC_JWKS_URI": "https://login.microsoftonline.com/tenant/discovery/v2.0/keys",
            "INTEGRENA_OIDC_AUDIENCE": "integrena-api,integrena-ops",
            "INTEGRENA_TRUSTED_PROXY_CIDRS": "10.0.0.0/8,172.16.0.0/12",
            "INTEGRENA_CELL_ORG_UNIT_ID": "opco_acme",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": "/var/run/integrena/authz.json",
            "INTEGRENA_SECRETS_DIR": "/var/run/integrena/secrets",
        }
    )
    assert settings.env is RuntimeEnvironment.PROD
    assert settings.instance_id == "acme-power"
    assert settings.clickhouse_enabled is True
    assert settings.clickhouse_url == "http://clickhouse.internal:8123"
    assert settings.oidc_allowed_audiences == ("integrena-api", "integrena-ops")
    assert settings.trusted_proxy_cidrs == ("10.0.0.0/8", "172.16.0.0/12")
    assert settings.cell_org_unit_id == "opco_acme"
    assert str(settings.authz_manifest_path) == "/var/run/integrena/authz.json"
    assert str(settings.secrets_dir) == "/var/run/integrena/secrets"
    assert settings.enabled_solutions == ("energy",)


@pytest.mark.unit
def test_cell_settings_allows_explicit_empty_enabled_solutions() -> None:
    settings = RuntimeSettings.from_env(
        {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": "  "}
    )
    assert settings.enabled_solutions == ()


@pytest.mark.unit
def test_cell_settings_normalizes_enabled_solutions_csv() -> None:
    settings = RuntimeSettings.from_env(
        {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": "Energy, Logistics_v2"}
    )
    assert settings.enabled_solutions == ("energy", "logistics_v2")


@pytest.mark.unit
def test_cell_settings_rejects_duplicate_enabled_solutions() -> None:
    with pytest.raises(ValueError, match="Duplicate solution plugin"):
        RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": "energy,ENERGY"}
        )


@pytest.mark.unit
def test_cell_settings_rejects_invalid_solution_plugin_name() -> None:
    with pytest.raises(ValueError, match="Invalid solution plugin name"):
        RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": "../escape"}
        )


@pytest.mark.unit
@pytest.mark.parametrize("bad_csv", [",", ", ,", "energy,,logistics", "energy,"])
def test_cell_settings_rejects_empty_csv_segments_in_enabled_solutions(bad_csv: str) -> None:
    with pytest.raises(ValueError, match="empty comma-separated entries"):
        RuntimeSettings.from_env({"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": bad_csv})


@pytest.mark.unit
def test_runtime_settings_parses_multi_tenant_mode() -> None:
    settings = RuntimeSettings.from_env(
        {"INTEGRENA_ENV": "local", "INTEGRENA_TENANCY_MODE": "multi_tenant"}
    )
    assert settings.tenancy_mode is TenancyMode.MULTI_TENANT


@pytest.mark.unit
def test_runtime_settings_rejects_unsupported_tenancy_mode() -> None:
    with pytest.raises(ValueError, match="Unsupported INTEGRENA_TENANCY_MODE"):
        RuntimeSettings.from_env({"INTEGRENA_ENV": "local", "INTEGRENA_TENANCY_MODE": "hybrid"})


@pytest.mark.unit
def test_runtime_settings_allows_omitted_iceberg_uri_in_prod() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "prod",
            "INTEGRENA_INSTANCE_ID": "saas-us-east",
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://app@pg.internal:5432/integrena",
            "INTEGRENA_TEMPORAL_ADDRESS": "temporal.internal:7233",
            "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS": "kafka.internal:9092",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "https://storage.internal:9000",
            "INTEGRENA_OBJECT_STORE_BUCKET": "integrena-prod",
            "INTEGRENA_OIDC_ISSUER_URL": "https://id.example.com",
            "INTEGRENA_OIDC_JWKS_URI": "https://id.example.com/.well-known/jwks.json",
            "INTEGRENA_OIDC_AUDIENCE": "integrena-api",
            "INTEGRENA_SECRETS_DIR": "/var/run/integrena/secrets",
        }
    )
    assert settings.iceberg_rest_uri == ""
    assert settings.tenancy_mode is TenancyMode.DEDICATED


@pytest.mark.unit
def test_runtime_settings_respects_explicit_empty_iceberg_uri_in_local() -> None:
    settings = RuntimeSettings.from_env(
        {"INTEGRENA_ENV": "local", "INTEGRENA_ICEBERG_REST_URI": ""}
    )
    assert settings.iceberg_rest_uri == ""


@pytest.mark.unit
@pytest.mark.parametrize("bad_id", ["../escape", "bad id", "has\nnewline", "-leading-dash"])
def test_runtime_settings_rejects_invalid_instance_id(bad_id: str) -> None:
    with pytest.raises(ValueError, match="Invalid INTEGRENA_INSTANCE_ID"):
        RuntimeSettings.from_env({"INTEGRENA_ENV": "local", "INTEGRENA_INSTANCE_ID": bad_id})


@pytest.mark.unit
def test_runtime_settings_defaults_statement_cache_size_zero_for_multi_tenant() -> None:
    mt = RuntimeSettings.from_env(
        {"INTEGRENA_ENV": "local", "INTEGRENA_TENANCY_MODE": "multi_tenant"}
    )
    dedicated = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    assert mt.db_statement_cache_size == 0
    assert dedicated.db_statement_cache_size is None


@pytest.mark.unit
def test_runtime_settings_rejects_negative_statement_cache_size() -> None:
    with pytest.raises(ValueError, match="INTEGRENA_DB_STATEMENT_CACHE_SIZE"):
        RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_DB_STATEMENT_CACHE_SIZE": "-1"}
        )
