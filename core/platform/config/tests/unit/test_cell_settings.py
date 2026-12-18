"""Unit tests for fail-closed CellSettings environment loading."""

from __future__ import annotations

import pytest

from config import CellEnvironment, CellSettings


def test_cell_settings_loads_local_defaults_in_local_env() -> None:
    settings = CellSettings.from_env({"INTEGRENA_ENV": "local"})
    assert settings.env is CellEnvironment.LOCAL
    assert settings.utility_id == "reference-sandbox"
    assert settings.clickhouse_enabled is False
    assert settings.object_store_access_key == "rustfsadmin"
    assert settings.object_store_secret_key == "rustfsadmin"


def test_cell_settings_rejects_unsupported_env() -> None:
    with pytest.raises(ValueError, match="Unsupported INTEGRENA_ENV"):
        CellSettings.from_env({"INTEGRENA_ENV": "staging"})


def test_cell_settings_fails_closed_when_prod_missing_required_vars() -> None:
    with pytest.raises(ValueError, match="INTEGRENA_UTILITY_ID"):
        CellSettings.from_env({"INTEGRENA_ENV": "prod"})


def test_cell_settings_requires_clickhouse_url_when_enabled_in_prod() -> None:
    with pytest.raises(ValueError, match="INTEGRENA_CLICKHOUSE_URL"):
        CellSettings.from_env(
            {
                "INTEGRENA_ENV": "prod",
                "INTEGRENA_CLICKHOUSE_ENABLED": "true",
            }
        )


def test_cell_settings_loads_explicit_prod_configuration() -> None:
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "prod",
            "INTEGRENA_UTILITY_ID": "acme-power",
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
    assert settings.env is CellEnvironment.PROD
    assert settings.utility_id == "acme-power"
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
    settings = CellSettings.from_env(
        {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": "  "}
    )
    assert settings.enabled_solutions == ()


@pytest.mark.unit
def test_cell_settings_normalizes_enabled_solutions_csv() -> None:
    settings = CellSettings.from_env(
        {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": "Energy, Logistics_v2"}
    )
    assert settings.enabled_solutions == ("energy", "logistics_v2")


@pytest.mark.unit
def test_cell_settings_rejects_duplicate_enabled_solutions() -> None:
    with pytest.raises(ValueError, match="Duplicate solution plugin"):
        CellSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": "energy,ENERGY"}
        )


@pytest.mark.unit
def test_cell_settings_rejects_invalid_solution_plugin_name() -> None:
    with pytest.raises(ValueError, match="Invalid solution plugin name"):
        CellSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": "../escape"}
        )


@pytest.mark.unit
@pytest.mark.parametrize("bad_csv", [",", ", ,", "energy,,logistics", "energy,"])
def test_cell_settings_rejects_empty_csv_segments_in_enabled_solutions(bad_csv: str) -> None:
    with pytest.raises(ValueError, match="empty comma-separated entries"):
        CellSettings.from_env({"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": bad_csv})
