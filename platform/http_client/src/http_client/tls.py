"""Hardened TLS 1.2+ and mutual-TLS SSLContext builders for outbound external connections."""

from __future__ import annotations

import ssl
from dataclasses import dataclass, field
from pathlib import Path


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


def _validate_jailed_file(root: Path, candidate: Path, *, label: str) -> bool:
    """Return True if candidate is a valid file jailed inside root; raise ValueError on escape/loop."""
    if not candidate.exists() and not candidate.is_symlink():
        return False
    try:
        resolved = candidate.resolve()
    except (OSError, RuntimeError) as exc:
        raise ValueError(f"Unresolvable mTLS file '{label}' in '{root}': {exc}") from None
    if not resolved.is_relative_to(root):
        raise ValueError(f"mTLS file '{label}' escapes mounted directory '{root}'.")
    if not resolved.is_file():
        raise ValueError(f"mTLS entry '{label}' in '{root}' is not a readable regular file.")
    return True


def resolve_mtls_config_from_dir(mtls_dir: Path | None) -> MtlsConfig | None:
    """Load mutual-TLS certificate paths from a mounted K8s ESO directory (jailed & fail-fast)."""
    if mtls_dir is None or not mtls_dir.is_dir():
        return None
    try:
        root = mtls_dir.resolve()
    except (OSError, RuntimeError) as exc:
        raise ValueError(f"Unresolvable mTLS directory '{mtls_dir}': {exc}") from None
    cert_path = root / "client.crt"
    key_path = root / "client.key"
    ca_path = root / "ca.crt"
    has_cert = _validate_jailed_file(root, cert_path, label="client.crt")
    has_key = _validate_jailed_file(root, key_path, label="client.key")
    if not has_cert and not has_key:
        return None
    if has_cert != has_key:
        raise ValueError(
            f"Incomplete mTLS bundle in '{root}': both client.crt and client.key are required."
        )
    has_ca = _validate_jailed_file(root, ca_path, label="ca.crt")
    # Return stable symlink paths under root (after jail check) so K8s ..data rotations remain valid.
    return MtlsConfig(
        client_cert_path=str(cert_path),
        client_key_path=str(key_path),
        ca_bundle_path=str(ca_path) if has_ca else None,
    )


__all__ = [
    "MtlsConfig",
    "build_default_tls_context",
    "build_mtls_ssl_context",
    "resolve_mtls_config_from_dir",
]
