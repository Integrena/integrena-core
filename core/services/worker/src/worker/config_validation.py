"""Worker startup config validation and Temporal/mTLS connection configuration builders."""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from pathlib import Path

from config import RuntimeSettings
from http_client import resolve_mtls_config_from_dir
from runtime import load_module_manifests
from runtime.worker import WorkerModuleSpec, resolve_worker_modules
from temporal import TemporalConnectionConfig, TemporalTlsConfig
from worker.pubsub_auth import build_kafka_security_config


def resolve_mtls_dir(
    settings: RuntimeSettings,
    environ: Mapping[str, str] | None,
) -> Path | None:
    """Resolve optional worker mTLS directory override from ``environ`` or ``settings``."""
    if environ is not None:
        raw = environ.get("INTEGRENA_MTLS_DIR", "").strip()
        return Path(raw) if raw else None
    return settings.mtls_dir


def build_temporal_connection_config(
    settings: RuntimeSettings,
    *,
    identity: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> TemporalConnectionConfig:
    """Build a centralized platform/temporal connection config with optional TLS/mTLS."""
    env_map = os.environ if environ is None else environ
    ca_cert = env_map.get("INTEGRENA_TEMPORAL_TLS_CA_CERT", "").strip() or None
    client_cert = env_map.get("INTEGRENA_TEMPORAL_TLS_CLIENT_CERT", "").strip() or None
    client_key = env_map.get("INTEGRENA_TEMPORAL_TLS_CLIENT_KEY", "").strip() or None
    domain = env_map.get("INTEGRENA_TEMPORAL_TLS_DOMAIN", "").strip() or None
    tls_cfg = (
        TemporalTlsConfig(
            ca_cert_path=ca_cert,
            client_cert_path=client_cert,
            client_key_path=client_key,
            domain=domain,
        )
        if any((ca_cert, client_cert, client_key, domain))
        else None
    )
    return TemporalConnectionConfig(
        target_host=settings.temporal_address,
        namespace=settings.temporal_namespace,
        tls=tls_cfg,
        identity=identity,
    )


def validate_worker_startup_config(
    settings: RuntimeSettings,
    *,
    environ: Mapping[str, str] | None = None,
    worker_modules: Sequence[WorkerModuleSpec] | None = None,
) -> None:
    """Validate mTLS bundle, Temporal TLS, Kafka security, RuntimeSettings, and enabled modules."""
    resolve_mtls_config_from_dir(resolve_mtls_dir(settings, environ))
    build_temporal_connection_config(settings, environ=environ)
    build_kafka_security_config(settings, environ=environ)
    if not settings.object_store_bucket.strip():
        raise ValueError("RuntimeSettings.object_store_bucket must be non-empty.")
    resolved_modules = (
        tuple(worker_modules)
        if worker_modules is not None
        else resolve_worker_modules(load_module_manifests(settings.enabled_modules))
    )
    for mod_spec in resolved_modules:
        if mod_spec.validate_startup_config is not None:
            mod_spec.validate_startup_config(settings, environ)


__all__ = [
    "build_temporal_connection_config",
    "resolve_mtls_dir",
    "validate_worker_startup_config",
]
