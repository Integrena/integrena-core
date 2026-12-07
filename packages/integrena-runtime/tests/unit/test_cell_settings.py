"""Unit tests for fail-closed CellSettings environment loading."""

from __future__ import annotations

import pytest

from integrena_runtime import CellSettings


def test_cell_settings_loads_local_defaults_in_local_env() -> None:
    settings = CellSettings.from_env({"INTEGRENA_ENV": "local"})
    assert settings.env == "local"
    assert settings.utility_id == "reference-sandbox"
    assert settings.clickhouse_enabled is False


def test_cell_settings_fails_closed_when_prod_missing_required_vars() -> None:
    with pytest.raises(ValueError, match="INTEGRENA_UTILITY_ID"):
        CellSettings.from_env({"INTEGRENA_ENV": "prod"})


def test_cell_settings_loads_explicit_prod_configuration() -> None:
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "prod",
            "INTEGRENA_UTILITY_ID": "acme-power",
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://app@pg.internal:5432/integrena",
            "INTEGRENA_TEMPORAL_ADDRESS": "temporal.internal:7233",
            "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS": "kafka.internal:9092",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "https://minio.internal:9000",
            "INTEGRENA_OBJECT_STORE_BUCKET": "acme-integrena-prod",
            "INTEGRENA_ICEBERG_REST_URI": "http://polaris.internal:8181/api/catalog",
            "INTEGRENA_OIDC_ISSUER_URL": "https://login.microsoftonline.com/tenant/v2.0",
            "INTEGRENA_OIDC_JWKS_URI": "https://login.microsoftonline.com/tenant/discovery/v2.0/keys",
            "INTEGRENA_SECRETS_DIR": "/var/run/integrena/secrets",
        }
    )
    assert settings.env == "prod"
    assert settings.utility_id == "acme-power"
    assert str(settings.secrets_dir) == "/var/run/integrena/secrets"
