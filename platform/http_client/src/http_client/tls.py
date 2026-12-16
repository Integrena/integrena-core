"""Hardened TLS 1.2+ and mutual-TLS SSLContext builders for outbound external connections."""

from __future__ import annotations

import ssl
from dataclasses import dataclass, field


@dataclass(frozen=True)
class MtlsConfig:
    """Mutual-TLS client certificate and CA bundle file paths (mounted via K8s ESO tmpfs)."""

    client_cert_path: str
    client_key_path: str
    ca_bundle_path: str | None = None
    key_password: str | None = field(default=None, repr=False)


def build_mtls_ssl_context(config: MtlsConfig) -> ssl.SSLContext:
    """Construct a hardened TLS 1.2+ SSLContext with client mTLS certificate chain."""
    ctx = ssl.create_default_context(
        purpose=ssl.Purpose.SERVER_AUTH,
        cafile=config.ca_bundle_path,
    )
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.load_cert_chain(
        certfile=config.client_cert_path,
        keyfile=config.client_key_path,
        password=config.key_password,
    )
    return ctx


def build_default_tls_context() -> ssl.SSLContext:
    """Construct a hardened TLS 1.2+ SSLContext using system trust roots."""
    ctx = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx


__all__ = [
    "MtlsConfig",
    "build_default_tls_context",
    "build_mtls_ssl_context",
]
