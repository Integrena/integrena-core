"""Unit tests for local authz manifest loading and mTLS connection certificate health checks."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from api.adapters import RepositoryConnectionHealthAdapter, load_cell_authz_directory
from api.ports import CertExpiryStatus
from config import CellSettings
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
)
from energy_canonical import ConnectionCategory

from ._temporal_replay_fakes import StubSingleConnectionRepo


def _local_authz_manifest_path() -> Path:
    return Path(__file__).resolve().parents[4] / "config" / "local" / "authz-manifest.json"


@pytest.mark.unit
async def test_local_authz_manifest_loads_cleanly(tmp_path: Path) -> None:
    authz_manifest = _local_authz_manifest_path()

    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": str(authz_manifest),
            "INTEGRENA_MTLS_DIR": str(tmp_path),
        }
    )
    assert settings.authz_manifest_path == authz_manifest
    assert settings.mtls_dir == tmp_path

    directory, rules = load_cell_authz_directory(
        manifest_path=settings.authz_manifest_path,
        cell_org_unit_id=settings.cell_org_unit_id,
        utility_id=settings.utility_id,
    )
    assert rules == ()
    assert await directory.get_org_unit_ancestor_chain("opco_root")
    assert (
        await directory.get_principal_snapshot("11111111-1111-4111-8111-111111111111") is not None
    )


@pytest.mark.unit
async def test_connection_health_reports_missing_cert_when_mtls_file_absent(
    tmp_path: Path,
) -> None:
    now = datetime.now(UTC)
    spec = ConnectionSpec(
        id="ig_con_cert_missing",
        slug="hes-lg",
        name="Landis+Gyr HES",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.internal/api",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="client.crt",
        status=ConnectionStatus.ACTIVE,
        created_at_utc=now,
        updated_at_utc=now,
    )
    adapter = RepositoryConnectionHealthAdapter(
        connection_repo=StubSingleConnectionRepo(spec),
        allowed_cert_root=tmp_path,
    )
    health = await adapter.list_connection_health()
    assert len(health) == 1
    assert health[0].cert_status is CertExpiryStatus.ERROR


@pytest.mark.unit
async def test_connection_health_fails_closed_when_cert_root_unconfigured() -> None:
    now = datetime.now(UTC)
    spec = ConnectionSpec(
        id="ig_con_no_root",
        slug="hes-no-root",
        name="Landis+Gyr HES",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.internal/api",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="client.crt",
        status=ConnectionStatus.ACTIVE,
        created_at_utc=now,
        updated_at_utc=now,
    )
    adapter = RepositoryConnectionHealthAdapter(
        connection_repo=StubSingleConnectionRepo(spec),
        allowed_cert_root=None,
    )
    health = await adapter.list_connection_health()
    assert len(health) == 1
    assert health[0].cert_status is CertExpiryStatus.ERROR
    assert health[0].reachable is False
    assert health[0].detail is not None
    assert "INTEGRENA_MTLS_DIR" in health[0].detail
