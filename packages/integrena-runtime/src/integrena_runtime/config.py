"""Typed, cloud-agnostic Single-Tenant Utility Cell settings loaded strictly from environment."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path


class CellEnvironment(StrEnum):
    """Supported deployment environments for a Single-Tenant Utility Cell."""

    LOCAL = "local"
    DEV = "dev"
    QA = "qa"
    UAT = "uat"
    PROD = "prod"


def _require_env(
    environ: Mapping[str, str],
    key: str,
    *,
    local_default: str,
    is_local: bool,
) -> str:
    raw = environ.get(key, "").strip()
    if raw:
        return raw
    if is_local:
        return local_default
    raise ValueError(f"Missing required environment variable '{key}' for non-local environment.")


@dataclass(frozen=True)
class CellSettings:
    """Explicit runtime configuration for one isolated Utility Cell (fail-closed in non-local)."""

    env: CellEnvironment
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
    def from_env(cls, environ: Mapping[str, str] | None = None) -> CellSettings:
        env_map = os.environ if environ is None else environ
        raw_env = env_map.get("INTEGRENA_ENV", CellEnvironment.LOCAL.value).strip().lower()
        resolved_env_name = raw_env or CellEnvironment.LOCAL.value
        try:
            env = CellEnvironment(resolved_env_name)
        except ValueError as exc:
            valid_envs = ", ".join(member.value for member in CellEnvironment)
            raise ValueError(
                f"Unsupported INTEGRENA_ENV '{resolved_env_name}'. Expected one of: {valid_envs}."
            ) from exc
        is_local = env is CellEnvironment.LOCAL
        clickhouse_enabled = (
            env_map.get("INTEGRENA_CLICKHOUSE_ENABLED", "false").strip().lower() == "true"
        )
        clickhouse_url = (
            _require_env(
                env_map,
                "INTEGRENA_CLICKHOUSE_URL",
                local_default="http://localhost:8123",
                is_local=is_local,
            )
            if clickhouse_enabled
            else env_map.get("INTEGRENA_CLICKHOUSE_URL", "").strip()
        )
        return cls(
            env=env,
            utility_id=_require_env(
                env_map,
                "INTEGRENA_UTILITY_ID",
                local_default="reference-sandbox",
                is_local=is_local,
            ),
            database_url=_require_env(
                env_map,
                "INTEGRENA_DATABASE_URL",
                local_default="postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
                is_local=is_local,
            ),
            temporal_address=_require_env(
                env_map,
                "INTEGRENA_TEMPORAL_ADDRESS",
                local_default="localhost:7233",
                is_local=is_local,
            ),
            temporal_namespace=env_map.get("INTEGRENA_TEMPORAL_NAMESPACE", "default").strip()
            or "default",
            kafka_bootstrap_servers=_require_env(
                env_map,
                "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS",
                local_default="localhost:19092",
                is_local=is_local,
            ),
            object_store_endpoint=_require_env(
                env_map,
                "INTEGRENA_OBJECT_STORE_ENDPOINT",
                local_default="http://localhost:9000",
                is_local=is_local,
            ),
            object_store_bucket=_require_env(
                env_map,
                "INTEGRENA_OBJECT_STORE_BUCKET",
                local_default="integrena-data",
                is_local=is_local,
            ),
            iceberg_rest_uri=_require_env(
                env_map,
                "INTEGRENA_ICEBERG_REST_URI",
                local_default="http://localhost:8181/api/catalog",
                is_local=is_local,
            ),
            clickhouse_enabled=clickhouse_enabled,
            clickhouse_url=clickhouse_url,
            oidc_issuer_url=_require_env(
                env_map,
                "INTEGRENA_OIDC_ISSUER_URL",
                local_default="http://localhost:8088/realms/integrena",
                is_local=is_local,
            ),
            oidc_jwks_uri=_require_env(
                env_map,
                "INTEGRENA_OIDC_JWKS_URI",
                local_default="http://localhost:8088/realms/integrena/protocol/openid-connect/certs",
                is_local=is_local,
            ),
            secrets_dir=Path(
                _require_env(
                    env_map,
                    "INTEGRENA_SECRETS_DIR",
                    local_default="/tmp/integrena-secrets",
                    is_local=is_local,
                )
            ),
        )
