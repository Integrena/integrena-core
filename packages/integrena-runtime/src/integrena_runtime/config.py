"""Typed, cloud-agnostic Single-Tenant Utility Cell settings loaded strictly from environment."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class CellSettings:
    """Explicit runtime configuration for one isolated Utility Cell (zero cloud discovery APIs)."""

    env: str
    utility_id: str
    database_url: str
    temporal_address: str
    temporal_namespace: str
    kafka_bootstrap_servers: str
    object_store_endpoint: str
    object_store_bucket: str
    iceberg_rest_uri: str
    clickhouse_enabled: bool
    clickhouse_url: str
    oidc_issuer_url: str
    oidc_jwks_uri: str
    secrets_dir: Path

    @classmethod
    def from_env(cls) -> CellSettings:
        return cls(
            env=os.environ.get("INTEGRENA_ENV", "local"),
            utility_id=os.environ.get("INTEGRENA_UTILITY_ID", "reference-sandbox"),
            database_url=os.environ.get(
                "INTEGRENA_DATABASE_URL",
                "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
            ),
            temporal_address=os.environ.get("INTEGRENA_TEMPORAL_ADDRESS", "localhost:7233"),
            temporal_namespace=os.environ.get("INTEGRENA_TEMPORAL_NAMESPACE", "default"),
            kafka_bootstrap_servers=os.environ.get(
                "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"
            ),
            object_store_endpoint=os.environ.get(
                "INTEGRENA_OBJECT_STORE_ENDPOINT", "http://localhost:9000"
            ),
            object_store_bucket=os.environ.get("INTEGRENA_OBJECT_STORE_BUCKET", "integrena-data"),
            iceberg_rest_uri=os.environ.get(
                "INTEGRENA_ICEBERG_REST_URI", "http://localhost:8181/api/catalog"
            ),
            clickhouse_enabled=os.environ.get("INTEGRENA_CLICKHOUSE_ENABLED", "false").lower()
            == "true",
            clickhouse_url=os.environ.get("INTEGRENA_CLICKHOUSE_URL", "http://localhost:8123"),
            oidc_issuer_url=os.environ.get(
                "INTEGRENA_OIDC_ISSUER_URL", "http://localhost:8088/realms/integrena"
            ),
            oidc_jwks_uri=os.environ.get(
                "INTEGRENA_OIDC_JWKS_URI",
                "http://localhost:8088/realms/integrena/protocol/openid-connect/certs",
            ),
            secrets_dir=Path(os.environ.get("INTEGRENA_SECRETS_DIR", "/tmp/integrena-secrets")),
        )
