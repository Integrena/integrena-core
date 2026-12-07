"""Unit tests for MountedSecretsProvider including Kubernetes atomic symlink volumes."""

from __future__ import annotations

from pathlib import Path

from integrena_runtime import MountedSecretsProvider


def test_mounted_secrets_provider_reads_valid_secret(tmp_path: Path) -> None:
    secret_file = tmp_path / "itron-mtls-cert"
    secret_file.write_text("CERT-DATA\n", encoding="utf-8")
    provider = MountedSecretsProvider(tmp_path)

    res = provider.get_secret("itron-mtls-cert")
    assert res.is_ok
    assert res.unwrap() == "CERT-DATA"


def test_mounted_secrets_provider_supports_kubernetes_symlink_layout(tmp_path: Path) -> None:
    version_dir = tmp_path / "..2026_12_07_12_00_00.12345"
    version_dir.mkdir()
    real_secret = version_dir / "landis-oauth-token"
    real_secret.write_text("TOKEN-XYZ\n", encoding="utf-8")

    data_link = tmp_path / "..data"
    data_link.symlink_to(version_dir)
    secret_link = tmp_path / "landis-oauth-token"
    secret_link.symlink_to(Path("..data") / "landis-oauth-token")

    provider = MountedSecretsProvider(tmp_path)
    res = provider.get_secret("landis-oauth-token")
    assert res.is_ok
    assert res.unwrap() == "TOKEN-XYZ"


def test_mounted_secrets_provider_rejects_path_traversal(tmp_path: Path) -> None:
    provider = MountedSecretsProvider(tmp_path)
    res = provider.get_secret("../etc/passwd")
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_SECRET_REF"


def test_mounted_secrets_provider_blocks_escaping_symlink(tmp_path: Path) -> None:
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    outside_secret = outside_dir / "private.key"
    outside_secret.write_text("LEAKED", encoding="utf-8")

    secrets_dir = tmp_path / "secrets"
    secrets_dir.mkdir()
    escape_link = secrets_dir / "escaped-secret"
    escape_link.symlink_to(outside_secret)

    provider = MountedSecretsProvider(secrets_dir)
    res = provider.get_secret("escaped-secret")
    assert res.is_err
    assert res.unwrap_err().code == "SECRET_NOT_FOUND"


def test_mounted_secrets_provider_returns_error_on_invalid_utf8(tmp_path: Path) -> None:
    binary_secret = tmp_path / "corrupt-cert"
    binary_secret.write_bytes(b"\xff\xfe\x00\x81")

    provider = MountedSecretsProvider(tmp_path)
    res = provider.get_secret("corrupt-cert")
    assert res.is_err
    assert res.unwrap_err().code == "SECRET_READ_FAILED"
