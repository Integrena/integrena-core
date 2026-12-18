"""Layer-1 HTTP security and edge-case tests: XFF, PEM cert confinement, DB 503, naive UTC, pipelines."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError
from starlette.requests import Request

from api import (
    ApiRuntime,
    CertExpiryStatus,
    OpsPage,
    PipelineStageStatusDto,
    create_app,
)
from api.adapters import DeclarativePipelineCatalogAdapter, inspect_pem_cert_file
from config import RuntimeSettings
from connections import PipelineEdge, PipelineGraphSpec, PipelineStageNode
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from http_api import resolve_client_ip

from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness


def _make_request(*, peer_ip: str, xff: str | None = None) -> Request:
    headers: list[tuple[bytes, bytes]] = []
    if xff is not None:
        headers.append((b"x-forwarded-for", xff.encode("latin-1")))
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/api/v1/deliveries",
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
    class _BrokenPlatformOpsStore(InMemoryPlatformOpsStore):
        async def list_deliveries(
            self,
            *,
            target_system: str | None = None,
            status: DeliveryStatus | str | None = None,
            correlation_id: str | None = None,
            external_ack_id: str | None = None,
            from_utc: datetime | None = None,
            to_utc: datetime | None = None,
            limit: int = 50,
            offset: int = 0,
        ) -> OpsPage[DeliveryLedgerEntry]:
            _ = (
                target_system,
                status,
                correlation_id,
                external_ack_id,
                from_utc,
                to_utc,
                limit,
                offset,
            )
            raise OperationalError("SELECT 1", {}, Exception("connection refused"))

    harness = OidcTestHarness()
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime,
        platform_ops_store=_BrokenPlatformOpsStore(),
    )
    client = TestClient(
        create_app(
            settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
            runtime=runtime,
            manifests=(),
        ),
        raise_server_exceptions=False,
    )
    resp = client.get(
        "/api/v1/deliveries",
        headers={"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"},
    )
    assert resp.status_code == 503
    assert resp.json()["detail"]["code"] == "OPS_STORE_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("path", "subject"),
    [
        ("/api/v1/deliveries", "usr_viewer"),
        ("/api/v1/audit-log", "usr_auditor"),
    ],
)
def test_platform_list_endpoints_reject_naive_from_utc_with_422(path: str, subject: str) -> None:
    harness = OidcTestHarness()
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime,
        platform_ops_store=InMemoryPlatformOpsStore(),
    )
    client = TestClient(
        create_app(
            settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
            runtime=runtime,
            manifests=(),
        )
    )
    resp = client.get(
        f"{path}?from_utc=2026-06-01T12:00:00",
        headers={"Authorization": f"Bearer {harness.mint_token(subject)}"},
    )
    assert resp.status_code == 422


@pytest.mark.unit
async def test_declarative_pipeline_catalog_skips_metrics_provider_when_specs_empty() -> None:
    class _FailingMetricsProvider:
        async def compute_stage_metrics(
            self,
            specs: Sequence[PipelineGraphSpec],
            *,
            since_utc: datetime,
        ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]:
            _ = (specs, since_utc)
            raise AssertionError("compute_stage_metrics must not be called when specs is empty")

    catalog = DeclarativePipelineCatalogAdapter(
        specs=(),
        metrics_provider=_FailingMetricsProvider(),
    )
    assert await catalog.list_pipelines() == ()


@pytest.mark.unit
async def test_declarative_pipeline_catalog_merges_live_stage_metrics() -> None:
    spec = PipelineGraphSpec(
        pipeline_id="generic_ingest",
        name="Generic Ingest",
        stages=(
            PipelineStageNode(stage_id="bronze", label="Bronze", kind="INGEST"),
            PipelineStageNode(stage_id="egress", label="Egress", kind="EGRESS"),
        ),
        edges=(PipelineEdge(source_stage_id="bronze", target_stage_id="egress"),),
    )

    class _StubMetricsProvider:
        async def compute_stage_metrics(
            self,
            specs: Sequence[PipelineGraphSpec],
            *,
            since_utc: datetime,
        ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]:
            assert since_utc == datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
            return {
                specs[0].pipeline_id: (
                    PipelineStageStatusDto(stage_id="bronze", processed_24h=500, failed_24h=3),
                )
            }

    catalog = DeclarativePipelineCatalogAdapter(
        specs=(spec,),
        metrics_provider=_StubMetricsProvider(),
        clock=lambda: datetime(2026, 6, 2, 0, 0, tzinfo=UTC),
    )
    pipelines = await catalog.list_pipelines()
    assert len(pipelines) == 1
    assert pipelines[0].spec.pipeline_id == "generic_ingest"
    assert pipelines[0].stage_metrics[0].processed_24h == 500
