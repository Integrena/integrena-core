"""Unit tests for jailed mTLS bundle resolution and PEP 562 lazy SOAP exports in http_client."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

import http_client
from http_client import resolve_mtls_config_from_dir


@pytest.mark.unit
def test_resolve_mtls_config_from_dir_returns_none_when_missing_or_empty(tmp_path: Path) -> None:
    assert resolve_mtls_config_from_dir(None) is None
    assert resolve_mtls_config_from_dir(tmp_path / "missing") is None
    assert resolve_mtls_config_from_dir(tmp_path) is None


@pytest.mark.unit
def test_resolve_mtls_config_from_dir_loads_valid_bundle(tmp_path: Path) -> None:
    (tmp_path / "client.crt").write_text("CERT", encoding="utf-8")
    (tmp_path / "client.key").write_text("KEY", encoding="utf-8")
    (tmp_path / "ca.crt").write_text("CA", encoding="utf-8")

    cfg = resolve_mtls_config_from_dir(tmp_path)
    assert cfg is not None
    root = tmp_path.resolve()
    assert cfg.client_cert_path == str(root / "client.crt")
    assert cfg.client_key_path == str(root / "client.key")
    assert cfg.ca_bundle_path == str(root / "ca.crt")


@pytest.mark.unit
def test_resolve_mtls_config_from_dir_rejects_partial_bundle(tmp_path: Path) -> None:
    (tmp_path / "client.crt").write_text("CERT", encoding="utf-8")
    with pytest.raises(ValueError, match="Incomplete mTLS bundle"):
        resolve_mtls_config_from_dir(tmp_path)


@pytest.mark.unit
def test_resolve_mtls_config_from_dir_rejects_escaping_symlinks(tmp_path: Path) -> None:
    mtls_root = tmp_path / "mtls"
    mtls_root.mkdir()
    outside = tmp_path / "outside.key"
    outside.write_text("OUTSIDE", encoding="utf-8")
    (mtls_root / "client.crt").write_text("CERT", encoding="utf-8")
    (mtls_root / "client.key").symlink_to(outside)

    with pytest.raises(ValueError, match="escapes mounted directory"):
        resolve_mtls_config_from_dir(mtls_root)


@pytest.mark.unit
def test_resolve_mtls_config_from_dir_rejects_broken_ca_symlink(tmp_path: Path) -> None:
    mtls_root = tmp_path / "mtls"
    mtls_root.mkdir()
    (mtls_root / "client.crt").write_text("CERT", encoding="utf-8")
    (mtls_root / "client.key").write_text("KEY", encoding="utf-8")
    (mtls_root / "ca.crt").symlink_to(mtls_root / "missing-ca.crt")

    with pytest.raises(ValueError, match="not a readable regular file"):
        resolve_mtls_config_from_dir(mtls_root)


@pytest.mark.unit
def test_http_client_lazy_soap_exports_defer_lxml_until_accessed() -> None:
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, http_client; "
                "assert 'lxml' not in sys.modules, 'lxml loaded eagerly'; "
                "from http_client import SoapMtlsClient; "
                "assert SoapMtlsClient is not None; "
                "assert 'lxml' in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    assert "SoapMtlsClient" in dir(http_client)
    with pytest.raises(AttributeError):
        _ = http_client.__getattr__("TotallyUnknownExport")
