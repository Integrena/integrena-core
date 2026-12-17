"""Security & edge-case tests for trusted-proxy XFF IP, Parquet bombs, cert confinement & DB 503 handlers."""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError
from starlette.requests import Request

from api import ApiRuntime, CertExpiryStatus, create_app, create_production_app
from api.adapters import (
    DeclarativePipelineCatalogAdapter,
    ParquetQuarantineQueryAdapter,
    inspect_pem_cert_file,
)
from api.application import GetHealthOverviewUseCase
from api.auth import resolve_client_ip
from config import CellSettings
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    OpsHealthMetricsSnapshot,
)

from ._fakes import FakeObjectStorage, InMemoryOpsStore, OidcTestHarness


def _make_request(*, peer_ip: str, xff: str | None = None) -> Request:
    headers: list[tuple[bytes, bytes]] = []
    if xff is not None:
        headers.append((b"x-forwarded-for", xff.encode("latin-1")))
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/api/v1/health/overview",
        "headers": headers,
        "client": (peer_ip, 54321),
    }
    return Request(scope)


@pytest.mark.unit
def test_resolve_client_ip_ignores_spoofed_xff_from_untrusted_peer() -> None:
    req = _make_request(peer_ip="203.0.113.9", xff="10.0.0.5")
    assert resolve_client_ip(req, trusted_proxy_cidrs=("10.244.0.0/16",)) == "203.0.113.9"


@pytest.mark.unit
def test_resolve_client_ip_extracts_rightmost_untrusted_hop_from_trusted_proxy() -> None:
    req = _make_request(
        peer_ip="10.244.1.12",
        xff="10.0.0.1, 198.51.100.44, 10.244.0.5",
    )
    assert resolve_client_ip(req, trusted_proxy_cidrs=("10.244.0.0/16",)) == "198.51.100.44"


@pytest.mark.unit
async def test_quarantine_adapter_rejects_corrupt_parquet_oversized_bomb() -> None:
    table = pa.table(
        {"meter_serial": ["M-1", "M-2"], "reason_code": ["PARSE_FAILURE", "PARSE_FAILURE"]}
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    storage = FakeObjectStorage(
        {
            "q/corrupt.parquet": b"not-a-parquet-file",
            "q/big.parquet": buf.getvalue(),
        }
    )
    adapter = ParquetQuarantineQueryAdapter(object_storage=storage, max_uncompressed_bytes=4)
    corrupt_res = await adapter.query_quarantine_rows(
        batch_id="ig_bat_1",
        quarantine_uri="q/corrupt.parquet",
    )
    assert corrupt_res.is_err
    assert corrupt_res.unwrap_err().code == "QUARANTINE_READ_ERROR"

    bomb_res = await adapter.query_quarantine_rows(
        batch_id="ig_bat_1",
        quarantine_uri="q/big.parquet",
    )
    assert bomb_res.is_err
    assert bomb_res.unwrap_err().code == "PARQUET_BOMB_DETECTED"

    bad_limit = await adapter.query_quarantine_rows(
        batch_id="ig_bat_1",
        quarantine_uri="q/big.parquet",
        limit=0,
    )
    assert bad_limit.is_err
    assert bad_limit.unwrap_err().code == "INVALID_PAGINATION"


@pytest.mark.unit
def test_inspect_pem_cert_file_blocks_root_escape(tmp_path: Path) -> None:
    allowed_dir = tmp_path / "secrets"
    allowed_dir.mkdir()
    outside = tmp_path / "outside.pem"
    outside.write_bytes(b"not-allowed")
    res = inspect_pem_cert_file(outside, allowed_cert_root=allowed_dir)
    assert res.status is CertExpiryStatus.ERROR
    assert res.detail is not None and "allowed_cert_root" in res.detail


@pytest.mark.unit
def test_sqlalchemy_error_handler_returns_structured_503() -> None:
    class _BrokenOpsStore(InMemoryOpsStore):
        async def get_24h_health_metrics(self, *, since_utc: datetime) -> OpsHealthMetricsSnapshot:
            _ = since_utc
            raise OperationalError("SELECT 1", {}, Exception("connection refused"))

    harness = OidcTestHarness()
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime,
        ops_store=_BrokenOpsStore(),
    )
    client = TestClient(
        create_app(settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}), runtime=runtime),
        raise_server_exceptions=False,
    )
    resp = client.get(
        "/api/v1/health/overview",
        headers={"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"},
    )
    assert resp.status_code == 503
    assert resp.json()["detail"]["code"] == "OPS_STORE_UNAVAILABLE"


@pytest.mark.unit
async def test_quarantine_adapter_falls_back_per_row_to_raw_captured_at() -> None:
    table = pa.table(
        {
            "meter_serial": ["M-1", "M-2"],
            "reason_code": ["PARSE_FAILURE", "PARSE_FAILURE"],
            "raw_measured_at": ["2026-06-01T00:00:00Z", None],
            "raw_captured_at": ["2026-06-01T00:01:00Z", "2026-06-01T00:16:00Z"],
        }
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    adapter = ParquetQuarantineQueryAdapter(
        object_storage=FakeObjectStorage({"q/fallback.parquet": buf.getvalue()})
    )
    res = await adapter.query_quarantine_rows(
        batch_id="ig_bat_fb",
        quarantine_uri="q/fallback.parquet",
        limit=10,
        offset=0,
    )
    assert res.is_ok
    page = res.unwrap()
    assert page.total_count == 2
    assert page.rows[0].interval_start_utc == "2026-06-01T00:00:00Z"
    assert page.rows[1].interval_start_utc == "2026-06-01T00:16:00Z"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("path", "subject"),
    [
        ("/api/v1/batches", "usr_viewer"),
        ("/api/v1/extractions", "usr_viewer"),
        ("/api/v1/deliveries", "usr_viewer"),
        ("/api/v1/meter-events", "usr_viewer"),
        ("/api/v1/audit-log", "usr_auditor"),
    ],
)
def test_list_endpoints_reject_naive_from_utc_with_422(path: str, subject: str) -> None:
    harness = OidcTestHarness()
    runtime = ApiRuntime(authz_runtime=harness.authz_runtime, ops_store=InMemoryOpsStore())
    client = TestClient(
        create_app(settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}), runtime=runtime)
    )
    resp = client.get(
        f"{path}?from_utc=2026-06-01T12:00:00",
        headers={"Authorization": f"Bearer {harness.mint_token(subject)}"},
    )
    assert resp.status_code == 422


@pytest.mark.unit
async def test_health_overview_returns_none_completeness_for_inflight_received_batches() -> None:
    now = datetime.now(UTC)
    pending = BatchManifest(
        id="ig_bat_pending",
        hes_vendor="itron",
        hes_endpoint_key="itron-1",
        bronze_uri="bronze/p.xml",
        bronze_sha256="a" * 64,
        bronze_bytes=12,
        raw_row_count=500,
        valid_row_count=0,
        quarantined_row_count=0,
        duplicate_row_count=0,
        status=BatchStatus.RECEIVED,
        received_at_utc=now - timedelta(minutes=5),
    )
    overview = await GetHealthOverviewUseCase(
        ops_store=InMemoryOpsStore(batches=(pending,)),
        utility_id="acme",
        env="local",
        clock=lambda: now,
    ).execute()
    assert overview.raw_rows_24h == 500
    assert overview.interval_completeness_pct is None


@pytest.mark.unit
async def test_declarative_pipeline_catalog_enriches_default_specs_with_live_metrics() -> None:
    catalog = DeclarativePipelineCatalogAdapter(ops_store=InMemoryOpsStore())
    pipelines = await catalog.list_pipelines()
    assert len(pipelines) == 3
    ids = {p.spec.pipeline_id for p in pipelines}
    assert ids == {"ami_interval_ingest", "mdm_scheduled_extraction", "outage_feeder_escalation"}


@pytest.mark.unit
def test_create_production_app_lifespan_wires_all_adapters_resets_on_shutdown(
    tmp_path: Path,
) -> None:
    manifest_path = tmp_path / "authz_manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "org_units": [
                    {
                        "org_unit_id": "opco_root",
                        "name": "Acme Power",
                        "level": "OPERATING_COMPANY",
                        "hierarchy_path": "opco_root",
                    },
                    {
                        "org_unit_id": "div_west",
                        "name": "West Division",
                        "level": "DIVISION",
                        "hierarchy_path": "opco_root.div_west",
                    },
                ],
                "principals": [
                    {
                        "user_id": "usr_prod_viewer",
                        "memberships": [{"org_unit_id": "opco_root", "scope": "SUBTREE"}],
                        "role_assignments": [
                            {"org_unit_id": "opco_root", "role_id": "role_ops_viewer"}
                        ],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://integrena-prod-test",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": str(manifest_path),
            "INTEGRENA_SECRETS_DIR": str(tmp_path),
        }
    )
    app = create_production_app(settings=settings)
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        runtime = app.state.runtime
        assert runtime.authz_runtime is not None
        assert runtime.ops_store is not None
        assert runtime.object_storage is not None
        assert runtime.quarantine_query is not None
        assert runtime.replay_coordinator is not None
        assert runtime.pipeline_catalog is not None
        assert runtime.connection_health is not None
    assert app.state.runtime.authz_runtime is None
