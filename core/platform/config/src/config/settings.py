"""Typed, cloud-agnostic Integrena runtime settings loaded strictly from environment."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path


class RuntimeEnvironment(StrEnum):
    """Supported deployment environments for an Integrena service instance."""

    LOCAL = "local"
    DEV = "dev"
    QA = "qa"
    UAT = "uat"
    PROD = "prod"


class TenancyMode(StrEnum):
    """Deployment isolation profile for core/services/{api,worker}."""

    DEDICATED = "dedicated"
    MULTI_TENANT = "multi_tenant"


class ObjectStoreScheme(StrEnum):
    """Supported cloud-agnostic object storage protocols (Rust obstore native dispatch)."""

    S3 = "s3"
    AZBLOB = "azblob"
    GCS = "gcs"


_INSTANCE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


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


_MODULE_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")


def _parse_csv_tuple(raw: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in raw.split(",") if item.strip())


DEFAULT_ENABLED_MODULES: tuple[str, ...] = ()


def _parse_enabled_modules(environ: Mapping[str, str]) -> tuple[str, ...]:
    if "INTEGRENA_ENABLED_MODULES" not in environ:
        return DEFAULT_ENABLED_MODULES
    raw = environ["INTEGRENA_ENABLED_MODULES"].strip()
    if not raw:
        return ()
    seen: set[str] = set()
    modules: list[str] = []
    for token in raw.split(","):
        cleaned = token.strip().lower()
        if not cleaned:
            raise ValueError(
                "INTEGRENA_ENABLED_MODULES must not contain empty comma-separated entries."
            )
        if not _MODULE_NAME_RE.fullmatch(cleaned):
            raise ValueError(
                f"Invalid module name {token!r} in INTEGRENA_ENABLED_MODULES. "
                "Expected lowercase identifier matching ^[a-z][a-z0-9_-]{0,63}$."
            )
        if cleaned in seen:
            raise ValueError(f"Duplicate module name {cleaned!r} in INTEGRENA_ENABLED_MODULES.")
        seen.add(cleaned)
        modules.append(cleaned)
    return tuple(modules)


def _parse_tenancy_mode(environ: Mapping[str, str]) -> TenancyMode:
    raw = environ.get("INTEGRENA_TENANCY_MODE", TenancyMode.DEDICATED.value).strip().lower()
    resolved = raw or TenancyMode.DEDICATED.value
    try:
        return TenancyMode(resolved)
    except ValueError as exc:
        valid = ", ".join(member.value for member in TenancyMode)
        raise ValueError(
            f"Unsupported INTEGRENA_TENANCY_MODE '{resolved}'. Expected one of: {valid}."
        ) from exc


def _parse_statement_cache_size(
    environ: Mapping[str, str], *, tenancy_mode: TenancyMode
) -> int | None:
    raw = environ.get("INTEGRENA_DB_STATEMENT_CACHE_SIZE")
    if raw is None or not raw.strip():
        return 0 if tenancy_mode is TenancyMode.MULTI_TENANT else None
    clean = raw.strip()
    try:
        parsed = int(clean)
    except ValueError as exc:
        raise ValueError(
            f"Invalid INTEGRENA_DB_STATEMENT_CACHE_SIZE '{clean}'. Expected a non-negative integer."
        ) from exc
    if parsed < 0:
        raise ValueError(
            f"Invalid INTEGRENA_DB_STATEMENT_CACHE_SIZE '{clean}'. Expected a non-negative integer."
        )
    return parsed


@dataclass(frozen=True)
class RuntimeSettings:
    """Explicit runtime configuration for a Dedicated Cell or Multi-Tenant host (fail-closed in non-local)."""

    env: RuntimeEnvironment
    instance_id: str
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
    tenancy_mode: TenancyMode = TenancyMode.DEDICATED
    db_statement_cache_size: int | None = None
    control_plane_database_url: str = ""
    mt_app_slug: str = "platform"
    oidc_allowed_audiences: tuple[str, ...] = ("integrena-api",)
    trusted_proxy_cidrs: tuple[str, ...] = ()
    cell_org_unit_id: str = "opco_root"
    authz_manifest_path: Path | None = None
    connectors_manifest_path: Path | None = None
    mtls_dir: Path | None = None
    object_store_access_key: str = ""
    object_store_secret_key: str = ""
    object_store_allow_http: bool = False
    object_store_scheme: ObjectStoreScheme = ObjectStoreScheme.S3
    object_store_region: str = ""
    egress_allow_private_ips: bool = False
    egress_allowed_cidrs: tuple[str, ...] = ()
    egress_allowed_hosts: tuple[str, ...] = ()
    enabled_modules: tuple[str, ...] = DEFAULT_ENABLED_MODULES

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> RuntimeSettings:
        env_map = os.environ if environ is None else environ
        raw_env = env_map.get("INTEGRENA_ENV", RuntimeEnvironment.LOCAL.value).strip().lower()
        resolved_env_name = raw_env or RuntimeEnvironment.LOCAL.value
        try:
            env = RuntimeEnvironment(resolved_env_name)
        except ValueError as exc:
            valid_envs = ", ".join(member.value for member in RuntimeEnvironment)
            raise ValueError(
                f"Unsupported INTEGRENA_ENV '{resolved_env_name}'. Expected one of: {valid_envs}."
            ) from exc
        is_local = env is RuntimeEnvironment.LOCAL
        tenancy_mode = _parse_tenancy_mode(env_map)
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
        raw_authz_manifest = env_map.get("INTEGRENA_AUTHZ_MANIFEST_PATH", "").strip()
        raw_connectors_manifest = env_map.get("INTEGRENA_CONNECTORS_MANIFEST_PATH", "").strip()
        raw_mtls_dir = env_map.get("INTEGRENA_MTLS_DIR", "").strip()
        cell_org_unit_id = (
            env_map.get("INTEGRENA_CELL_ORG_UNIT_ID", "opco_root").strip() or "opco_root"
        )
        raw_allow_http = env_map.get(
            "INTEGRENA_OBJECT_STORE_ALLOW_HTTP",
            "true" if is_local else "false",
        )
        raw_egress_private = env_map.get(
            "INTEGRENA_EGRESS_ALLOW_PRIVATE_IPS",
            "true" if is_local else "false",
        )
        raw_scheme = (
            env_map.get("INTEGRENA_OBJECT_STORE_SCHEME", ObjectStoreScheme.S3.value).strip().lower()
            or ObjectStoreScheme.S3.value
        )
        try:
            object_store_scheme = ObjectStoreScheme(raw_scheme)
        except ValueError as exc:
            valid_schemes = ", ".join(member.value for member in ObjectStoreScheme)
            raise ValueError(
                f"Unsupported INTEGRENA_OBJECT_STORE_SCHEME '{raw_scheme}'. "
                f"Expected one of: {valid_schemes}."
            ) from exc
        instance_id = _require_env(
            env_map,
            "INTEGRENA_INSTANCE_ID",
            local_default="reference-sandbox",
            is_local=is_local,
        )
        if not _INSTANCE_ID_RE.fullmatch(instance_id):
            raise ValueError(
                f"Invalid INTEGRENA_INSTANCE_ID '{instance_id}'. "
                "Expected 1-64 characters matching ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$."
            )
        database_url = _require_env(
            env_map,
            "INTEGRENA_DATABASE_URL",
            local_default="postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
            is_local=is_local,
        )
        raw_cp_url = env_map.get("INTEGRENA_CONTROL_PLANE_DATABASE_URL", "").strip()
        if tenancy_mode is TenancyMode.MULTI_TENANT:
            control_plane_database_url = raw_cp_url or _require_env(
                env_map,
                "INTEGRENA_CONTROL_PLANE_DATABASE_URL",
                local_default=database_url,
                is_local=is_local,
            )
        else:
            control_plane_database_url = raw_cp_url
        mt_app_slug = env_map.get("INTEGRENA_MT_APP_SLUG", "platform").strip() or "platform"
        temporal_address = _require_env(
            env_map,
            "INTEGRENA_TEMPORAL_ADDRESS",
            local_default="localhost:7233",
            is_local=is_local,
        )
        kafka_bootstrap_servers = _require_env(
            env_map,
            "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS",
            local_default="localhost:19092",
            is_local=is_local,
        )
        object_store_endpoint = _require_env(
            env_map,
            "INTEGRENA_OBJECT_STORE_ENDPOINT",
            local_default="http://localhost:9000",
            is_local=is_local,
        )
        object_store_bucket = _require_env(
            env_map,
            "INTEGRENA_OBJECT_STORE_BUCKET",
            local_default="integrena-data",
            is_local=is_local,
        )
        if "INTEGRENA_ICEBERG_REST_URI" in env_map:
            iceberg_rest_uri = env_map["INTEGRENA_ICEBERG_REST_URI"].strip()
        else:
            iceberg_rest_uri = "http://localhost:8181/api/catalog" if is_local else ""
        oidc_issuer_url = _require_env(
            env_map,
            "INTEGRENA_OIDC_ISSUER_URL",
            local_default="http://localhost:8088/realms/integrena",
            is_local=is_local,
        )
        oidc_jwks_uri = _require_env(
            env_map,
            "INTEGRENA_OIDC_JWKS_URI",
            local_default="http://localhost:8088/realms/integrena/protocol/openid-connect/certs",
            is_local=is_local,
        )
        raw_audiences = _require_env(
            env_map,
            "INTEGRENA_OIDC_AUDIENCE",
            local_default="integrena-api",
            is_local=is_local,
        )
        oidc_allowed_audiences = _parse_csv_tuple(raw_audiences)
        if not oidc_allowed_audiences:
            raise ValueError("INTEGRENA_OIDC_AUDIENCE must contain at least one non-empty value.")
        return cls(
            env=env,
            instance_id=instance_id,
            tenancy_mode=tenancy_mode,
            db_statement_cache_size=_parse_statement_cache_size(env_map, tenancy_mode=tenancy_mode),
            control_plane_database_url=control_plane_database_url,
            mt_app_slug=mt_app_slug,
            database_url=database_url,
            temporal_address=temporal_address,
            temporal_namespace=env_map.get("INTEGRENA_TEMPORAL_NAMESPACE", "default").strip()
            or "default",
            kafka_bootstrap_servers=kafka_bootstrap_servers,
            object_store_endpoint=object_store_endpoint,
            object_store_bucket=object_store_bucket,
            iceberg_rest_uri=iceberg_rest_uri,
            clickhouse_enabled=clickhouse_enabled,
            clickhouse_url=clickhouse_url,
            oidc_issuer_url=oidc_issuer_url,
            oidc_jwks_uri=oidc_jwks_uri,
            secrets_dir=Path(
                _require_env(
                    env_map,
                    "INTEGRENA_SECRETS_DIR",
                    local_default="/tmp/secret-store",
                    is_local=is_local,
                )
            ),
            oidc_allowed_audiences=oidc_allowed_audiences,
            trusted_proxy_cidrs=_parse_csv_tuple(env_map.get("INTEGRENA_TRUSTED_PROXY_CIDRS", "")),
            cell_org_unit_id=cell_org_unit_id,
            authz_manifest_path=Path(raw_authz_manifest) if raw_authz_manifest else None,
            connectors_manifest_path=(
                Path(raw_connectors_manifest) if raw_connectors_manifest else None
            ),
            mtls_dir=Path(raw_mtls_dir) if raw_mtls_dir else None,
            object_store_access_key=env_map.get(
                "INTEGRENA_OBJECT_STORE_ACCESS_KEY",
                "rustfsadmin" if is_local else "",
            ).strip(),
            object_store_secret_key=env_map.get(
                "INTEGRENA_OBJECT_STORE_SECRET_KEY",
                "rustfsadmin" if is_local else "",
            ).strip(),
            object_store_allow_http=raw_allow_http.strip().lower() == "true",
            object_store_scheme=object_store_scheme,
            object_store_region=(
                env_map.get("INTEGRENA_OBJECT_STORE_REGION", "").strip()
                or env_map.get("AWS_REGION", "").strip()
            ),
            egress_allow_private_ips=raw_egress_private.strip().lower() == "true",
            egress_allowed_cidrs=_parse_csv_tuple(
                env_map.get("INTEGRENA_EGRESS_ALLOWED_CIDRS", "")
            ),
            egress_allowed_hosts=_parse_csv_tuple(
                env_map.get("INTEGRENA_EGRESS_ALLOWED_HOSTS", "")
            ),
            enabled_modules=_parse_enabled_modules(env_map),
        )
