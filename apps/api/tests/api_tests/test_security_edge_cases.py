"""Security & edge-case tests for trusted-proxy XFF IP, Parquet bombs, cert confinement & DB 503 handlers."""

from __future__ import annotations

import io
import json
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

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
from api.application import (
    CreateWebhookEventRouteCommand,
    CreateWebhookEventRouteUseCase,
    GetHealthOverviewUseCase,
    SaveConnectionEntitiesCommand,
    SaveConnectionEntitiesUseCase,
    UpsertConnectionEntityInput,
)
from api.ports import AuthenticatedOperator, WorkflowOperationsPort
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from config import CellSettings
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    PlatformConnectionCategory,
)
from delivery_ledger import DeliveryLedgerEntry, DeliveryTransport
from energy_api_plugin import (
    EnergyPipelineMetricsProvider,
    default_energy_pipeline_specs,
)
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    OpsHealthMetricsSnapshot,
)
from http_api import resolve_client_ip
from plugins.api import compose_api_plugin_bundle
from seedwork import DomainError, Result
from temporal import (
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
)
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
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
    store = InMemoryOpsStore()
    catalog = DeclarativePipelineCatalogAdapter(
        specs=default_energy_pipeline_specs(),
        metrics_provider=EnergyPipelineMetricsProvider(
            metrics_reader=lambda since_utc: store.get_24h_health_metrics(since_utc=since_utc)
        ),
    )
    pipelines = await catalog.list_pipelines()
    assert len(pipelines) == 3
    ids = {p.spec.pipeline_id for p in pipelines}
    assert ids == {"ami_interval_ingest", "mdm_scheduled_extraction", "outage_feeder_escalation"}


@pytest.mark.unit
def test_create_app_platform_only_mode_exposes_platform_connectors_only() -> None:
    harness = OidcTestHarness()
    token = harness.mint_token("usr_viewer")
    app = create_app(
        settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            ops_store=InMemoryOpsStore(),
        ),
        plugins=(),
    )
    client = TestClient(app)
    resp = client.get(
        "/api/v1/connections/catalog",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    vendors = {item["vendor"] for item in resp.json()["items"]}
    assert vendors == {"generic_rest", "kafka", "sftp", "webhook"}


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
    assert app.title == "Integrena Energy Operations Cockpit API"
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        runtime = app.state.api_host
        assert runtime.authz_runtime is not None
        assert runtime.ops_store is not None
        assert runtime.object_storage is not None
        assert runtime.quarantine_query is not None
        assert runtime.replay_coordinator is not None
        assert runtime.pipeline_catalog is not None
        assert runtime.connection_health is not None
        assert runtime.plugin_bundle is not None
        assert runtime.plugin_bundle.plugin_names == ("energy",)
        assert runtime.policy_registry is runtime.plugin_bundle.policy_type_registry
        assert runtime.discovery_connector is not None
    assert app.state.api_host.authz_runtime is None


@pytest.mark.unit
def test_create_production_app_platform_only_mode_wires_empty_bundle(
    tmp_path: Path,
) -> None:
    manifest_path = tmp_path / "authz_manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "org_units": [
                    {
                        "org_unit_id": "opco_root",
                        "name": "Platform Root",
                        "level": "OPERATING_COMPANY",
                        "hierarchy_path": "opco_root",
                    }
                ],
                "principals": [],
            }
        ),
        encoding="utf-8",
    )
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_SOLUTIONS": "",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://integrena-prod-platform-only",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": str(manifest_path),
            "INTEGRENA_SECRETS_DIR": str(tmp_path),
        }
    )
    app = create_production_app(settings=settings)
    assert app.title == "Integrena Operations Cockpit API"
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        runtime = app.state.api_host
        assert runtime.plugin_bundle is not None
        assert runtime.plugin_bundle.plugin_names == ()
        assert runtime.plugin_bundle.workflow_catalog == ()
        assert runtime.plugin_bundle.pipeline_specs == ()
    assert app.state.api_host.authz_runtime is None


@pytest.mark.unit
def test_create_app_rejects_duplicate_plugin_configuration() -> None:
    with pytest.raises(ValueError, match="Cannot pass both 'plugins' and a 'runtime'"):
        create_app(
            settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}),
            runtime=ApiRuntime(
                authz_runtime=None,
                plugin_bundle=compose_api_plugin_bundle(()),
            ),
            plugins=(),
        )


@pytest.mark.unit
def test_platform_only_mode_rejects_energy_connection_category() -> None:
    harness = OidcTestHarness()
    token = harness.mint_token("usr_operator")
    ops_store = InMemoryOpsStore()
    app = create_app(
        settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            ops_store=ops_store,
            connection_repo=cast("ConnectionRepositoryPort", object()),
            allow_http_endpoints=True,
        ),
        plugins=(),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/connections",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "slug": "hes-blocked",
            "name": "Blocked HES",
            "category": "HES",
            "vendor": "landis_gyr",
            "protocol": "REST",
            "endpoint_url": "https://hes.example.com/api",
            "auth_type": "NONE",
        },
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["code"] == "UNSUPPORTED_CONNECTION_CATEGORY"


@pytest.mark.unit
def test_platform_only_mode_masks_delivery_payload_without_pii_viewer() -> None:
    harness = OidcTestHarness()
    token = harness.mint_token("usr_viewer")
    ops_store = InMemoryOpsStore()
    entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-plat-only-pii",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type="METER_EVENT",
        source_ref_id="mev-1",
        correlation_id="corr-1",
        payload_sha256="a" * 64,
        request_payload_json={"secret_customer": "Jane Doe"},
        record_count=1,
        created_at_utc=datetime(2026, 6, 1, tzinfo=UTC),
    ).unwrap()
    ops_store.deliveries[entry.id] = entry

    app = create_app(
        settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            ops_store=ops_store,
        ),
        plugins=(),
    )
    client = TestClient(app)
    resp = client.get(
        f"/api/v1/deliveries/{entry.id}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    assert resp.json()["request_payload_json"] is None


@pytest.mark.unit
def test_platform_only_mode_list_workflows_empty_category_returns_200_empty() -> None:
    class _StrictWorkflowOps:
        def __init__(self) -> None:
            self.calls = 0

        async def list_workflows(
            self,
            *,
            status: WorkflowExecutionStatus | None = None,
            workflow_type: str | None = None,
            workflow_types: Sequence[str] | None = None,
            task_queue: str | None = None,
            workflow_id_prefix: str | None = None,
            page_size: int = 25,
            next_page_token: str | None = None,
        ) -> Result[WorkflowExecutionPage, DomainError]:
            _ = (
                status,
                workflow_type,
                workflow_types,
                task_queue,
                workflow_id_prefix,
                page_size,
                next_page_token,
            )
            self.calls += 1
            raise AssertionError("list_workflows must not be called for an empty category filter")

    harness = OidcTestHarness()
    token = harness.mint_token("usr_viewer")
    wf_ops = _StrictWorkflowOps()
    app = create_app(
        settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            workflow_ops=cast("WorkflowOperationsPort", wf_ops),
        ),
        plugins=(),
    )
    client = TestClient(app)
    resp = client.get(
        "/api/v1/workflows?category=BUSINESS",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    assert resp.json() == {"items": [], "next_page_token": None}
    assert wf_ops.calls == 0


@pytest.mark.unit
async def test_declarative_pipeline_catalog_skips_health_metrics_when_specs_empty() -> None:
    async def _fail_reader(_since_utc: datetime) -> OpsHealthMetricsSnapshot:
        raise AssertionError("metrics_reader must not be called when specs is empty")

    catalog = DeclarativePipelineCatalogAdapter(
        specs=(),
        metrics_provider=EnergyPipelineMetricsProvider(metrics_reader=_fail_reader),
    )
    assert await catalog.list_pipelines() == ()


def _make_operator(subject: str, roles: tuple[str, ...]) -> AuthenticatedOperator:
    return AuthenticatedOperator(
        subject=subject,
        org_unit_id="opco_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=roles,
        ),
        client_ip="127.0.0.1",
        roles=roles,
    )


@pytest.mark.unit
async def test_save_connection_entities_platform_only_rejects_unregistered_entity_type() -> None:
    conn = ConnectionSpec.create(
        slug="generic-api",
        name="Generic API",
        category=PlatformConnectionCategory.GENERIC,
        vendor="generic",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://api.example.com",
        auth_type=ConnectionAuthType.NONE,
        now_utc=datetime(2026, 6, 1, tzinfo=UTC),
    ).unwrap()

    class _SingleConnectionRepo:
        async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
            return conn if connection_id == conn.id else None

        async def list_entities(self, connection_id: str) -> tuple[object, ...]:
            _ = connection_id
            return ()

    use_case = SaveConnectionEntitiesUseCase(
        connection_repo=cast("ConnectionRepositoryPort", _SingleConnectionRepo()),
        clock=lambda: datetime(2026, 6, 1, tzinfo=UTC),
    )
    operator = _make_operator("usr_operator", ("operator",))
    res = await use_case.execute(
        SaveConnectionEntitiesCommand(
            connection_id=conn.id,
            entities=(
                UpsertConnectionEntityInput(
                    source_entity_name="meters",
                    canonical_entity_type="METER_ASSET",
                ),
            ),
        ),
        operator=operator,
    )
    assert res.is_err
    assert res.unwrap_err().code == "UNSUPPORTED_ENTITY"


@pytest.mark.unit
async def test_create_webhook_event_route_platform_only_rejects_unallowlisted_workflow() -> None:
    endpoint = WebhookEndpoint.create(
        endpoint_slug="inbound-events",
        name="Inbound Events",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="env://WEBHOOK_SECRET",
        now_utc=datetime(2026, 6, 1, tzinfo=UTC),
    ).unwrap()

    class _SingleWebhookRepo:
        async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None:
            return endpoint if endpoint_id == endpoint.id else None

    use_case = CreateWebhookEventRouteUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _SingleWebhookRepo()),
        clock=lambda: datetime(2026, 6, 1, tzinfo=UTC),
    )
    operator = _make_operator("usr_admin", ("admin",))
    res = await use_case.execute(
        CreateWebhookEventRouteCommand(
            endpoint_id=endpoint.id,
            event_pattern="disconnect.requested",
            payload_semantic=PayloadSemantic.COMMAND,
            dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
            target_ref="energy.RemoteDisconnectBatchWorkflow",
        ),
        operator=operator,
    )
    assert res.is_err
    assert res.unwrap_err().code == "WORKFLOW_NOT_WEBHOOK_TRIGGERABLE"


@pytest.mark.unit
def test_workflow_detail_platform_only_masks_outage_pipeline_payload() -> None:
    harness = OidcTestHarness()
    token = harness.mint_token("usr_viewer")
    ops_store = InMemoryOpsStore()
    entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-wf-detail-mask",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type="METER_EVENT",
        source_ref_id="wf-outage-1",
        correlation_id="wf-outage-1",
        payload_sha256="b" * 64,
        request_payload_json={"customer_name": "Sensitive Utility Customer"},
        record_count=1,
        created_at_utc=datetime(2026, 6, 1, tzinfo=UTC),
    ).unwrap()
    ops_store.deliveries[entry.id] = entry

    summary = WorkflowExecutionSummary(
        workflow_id="wf-outage-1",
        run_id="run-1",
        workflow_type="energy.OutageBatchWorkflow",
        status=WorkflowExecutionStatus.COMPLETED,
        task_queue="integrena-critical",
        start_time_utc=datetime(2026, 6, 1, tzinfo=UTC),
        close_time_utc=datetime(2026, 6, 1, 0, 1, tzinfo=UTC),
        execution_duration_ms=60_000,
        history_length=5,
    )

    class _DetailWorkflowOps:
        async def get_workflow_detail(
            self, workflow_id: str, *, run_id: str | None = None
        ) -> Result[WorkflowExecutionDetail, DomainError]:
            _ = (workflow_id, run_id)
            return Result.ok(
                WorkflowExecutionDetail(
                    summary=summary,
                    steps=(),
                    history_truncated=False,
                    total_history_length=5,
                )
            )

    app = create_app(
        settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            ops_store=ops_store,
            workflow_ops=cast("WorkflowOperationsPort", _DetailWorkflowOps()),
        ),
        plugins=(),
    )
    client = TestClient(app)
    resp = client.get(
        "/api/v1/workflows/wf-outage-1",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert len(body["deliveries"]) == 1
    assert body["deliveries"][0]["request_payload_json"] is None
