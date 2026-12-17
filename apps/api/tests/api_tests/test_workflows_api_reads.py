"""SRP API tests for /api/v1/workflows read endpoints, pipeline context, and catalog enrichment."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import cast

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import (
    ApiRuntime,
    OpsStorePort,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
)
from audit import RawEventAudit, RawEventStatus
from authz import PlatformCapability
from config import CellSettings
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    SyncMode,
)
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport
from energy_canonical import CanonicalSyncEntityType, ConnectionCategory, DeliverySourceRefType
from seedwork import DomainError, Result, ValidationError
from temporal import (
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowSchedulePage,
    WorkflowScheduleSummary,
)

from ._workflow_test_fakes import StubAuthzRuntime, StubOpsStore, StubWorkflowOps


def _build_pipeline_context() -> WorkflowPipelineContext:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    raw = RawEventAudit.received(
        source_system="landis_gyr",
        event_type="stream:energy.outages.realtime",
        external_dedup_key="batch-xyz",
        payload_sha256="a" * 64,
        payload_bytes=120,
        received_at_utc=now,
        correlation_id="batch-xyz",
        http_status_code=200,
        request_payload_json={"batchId": "batch-xyz", "receivedCount": 1},
        response_payload_json={"processedCount": 1, "status": "NORMALIZED"},
    ).unwrap()
    raw = RawEventAudit(
        id=raw.id,
        source_system=raw.source_system,
        event_type=raw.event_type,
        external_dedup_key=raw.external_dedup_key,
        payload_sha256=raw.payload_sha256,
        payload_bytes=raw.payload_bytes,
        status=RawEventStatus.NORMALIZED,
        received_at_utc=now,
        correlation_id="batch-xyz",
        http_status_code=200,
        request_payload_json=raw.request_payload_json,
        response_payload_json=raw.response_payload_json,
        processed_at_utc=now,
    )
    dlv = DeliveryLedgerEntry(
        id="ig_dlv_wf_1",
        idempotency_key="oms:rt:feeder:FDR-1:xyz",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="FDR-1",
        status=DeliveryStatus.DELIVERED,
        attempt_count=2,
        payload_sha256="b" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
        correlation_id="batch-xyz",
        http_status_code=202,
        external_ack_id="oms-ack-xyz",
        request_payload_json={"clusterRefId": "FDR-1", "count": 1},
        response_payload_json={"ackId": "oms-ack-xyz", "accepted": 1},
    )
    return WorkflowPipelineContext(
        correlation_id="batch-xyz",
        raw_event=raw,
        deliveries=(dlv,),
        batch_records=(
            WorkflowPipelineBatchRecord(
                entity_key="meter_events",
                record_id="ig_mev_1",
                display_key="HES-OUT-1",
                secondary_key="LG-100001",
                summary="FEEDER · FDR-1",
                status="OPEN",
                delivery_status="DELIVERED",
            ),
        ),
    )


def _build_rich_workflow_client() -> TestClient:
    now = datetime(2026, 12, 15, 10, 0, 0, tzinfo=UTC)
    conn = ConnectionSpec.create(
        slug="sap-isu-prod",
        name="SAP IS-U",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/sap",
        auth_type=ConnectionAuthType.NONE,
        now_utc=now,
    ).unwrap()
    ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Consumer",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        sync_mode=SyncMode.SCHEDULED,
        schedule_interval="15m",
        now_utc=now,
    ).unwrap()
    sched_id = f"sync-sched-{conn.id}-{ent.id}"

    class _StubConnRepo:
        async def list_connections(self) -> tuple[ConnectionSpec, ...]:
            return (conn,)

        async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
            return (ent,)

    class _RichWorkflowOps(StubWorkflowOps):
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
            _ = (status, task_queue, workflow_id_prefix, page_size, next_page_token)
            all_items = (
                WorkflowExecutionSummary(
                    workflow_id=f"sync:{conn.id}:{ent.id}:ig_run_0001",
                    run_id="run-sync-1",
                    workflow_type="energy.ConnectionEntitySyncWorkflow",
                    status=WorkflowExecutionStatus.COMPLETED,
                    task_queue="default",
                    start_time_utc=now,
                    close_time_utc=now,
                    execution_duration_ms=220,
                    history_length=12,
                ),
                WorkflowExecutionSummary(
                    workflow_id="stream-outage_telemetry-4f2ade5042",
                    run_id="run-out-1",
                    workflow_type="energy.OutageBatchWorkflow",
                    status=WorkflowExecutionStatus.COMPLETED,
                    task_queue="critical",
                    start_time_utc=now,
                    close_time_utc=now,
                    execution_duration_ms=600,
                    history_length=11,
                ),
            )
            if workflow_types is not None and not workflow_types:
                return Result.fail(
                    ValidationError(
                        code="INVALID_WORKFLOW_FILTER",
                        message="workflow_types filter must be non-empty.",
                    )
                )
            allowed_types = set(workflow_types) if workflow_types is not None else None
            filtered = tuple(
                i
                for i in all_items
                if (workflow_type is None or i.workflow_type == workflow_type)
                and (allowed_types is None or i.workflow_type in allowed_types)
            )
            return Result.ok(WorkflowExecutionPage(items=filtered, next_page_token=None))

        async def list_schedules(
            self, *, page_size: int = 25, next_page_token: str | None = None
        ) -> Result[WorkflowSchedulePage, DomainError]:
            _ = (page_size, next_page_token)
            return Result.ok(
                WorkflowSchedulePage(
                    items=(
                        WorkflowScheduleSummary(
                            schedule_id=sched_id,
                            workflow_type="energy.ConnectionEntitySyncWorkflow",
                            paused=False,
                            notes=None,
                            cadence_label="Every 15m",
                            next_action_utc=now,
                            recent_action_count=4,
                        ),
                    ),
                    next_page_token=None,
                )
            )

    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            ops_store=cast("OpsStorePort", StubOpsStore()),
            workflow_ops=_RichWorkflowOps(),
            connection_repo=cast("ConnectionRepositoryPort", _StubConnRepo()),
        ),
    )
    return TestClient(app)


@pytest.mark.unit
def test_workflow_detail_returns_telemetry_pipeline_context() -> None:
    ctx = _build_pipeline_context()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            ops_store=cast("OpsStorePort", StubOpsStore(pipeline_context=ctx)),
            workflow_ops=StubWorkflowOps(detail_workflow_type="energy.OutageBatchWorkflow"),
        ),
    )
    resp = TestClient(app).get(
        "/api/v1/workflows/stream-outage_telemetry-batch-xyz",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["correlation_id"] == "batch-xyz"
    assert body["raw_event"]["request_payload_json"]["batchId"] == "batch-xyz"
    assert body["raw_event"]["response_payload_json"]["processedCount"] == 1
    assert len(body["deliveries"]) == 1
    assert body["deliveries"][0]["request_payload_json"]["clusterRefId"] == "FDR-1"
    assert body["deliveries"][0]["response_payload_json"]["ackId"] == "oms-ack-xyz"
    assert body["batch_records"][0]["record_id"] == "ig_mev_1"
    assert body["batch_records"][0]["delivery_status"] == "DELIVERED"


@pytest.mark.unit
def test_workflow_detail_redacts_non_allowlisted_workflow_payloads() -> None:
    ctx = _build_pipeline_context()
    pii_app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            ops_store=cast("OpsStorePort", StubOpsStore(pipeline_context=ctx)),
            workflow_ops=StubWorkflowOps(detail_workflow_type="energy.ReplayWorkflow"),
        ),
    )
    redacted_resp = TestClient(pii_app).get(
        "/api/v1/workflows/replay-sensitive-1",
        headers={"Authorization": "Bearer tok"},
    )
    assert redacted_resp.status_code == 200
    redacted_body = redacted_resp.json()
    assert redacted_body["raw_event"]["request_payload_json"] is None
    assert redacted_body["deliveries"][0]["request_payload_json"] is None


@pytest.mark.unit
def test_workflow_catalog_maps_display_names_from_latest_runs() -> None:
    client = _build_rich_workflow_client()
    catalog = client.get("/api/v1/workflows/catalog", headers={"Authorization": "Bearer tok"})
    assert catalog.status_code == 200
    catalog_by_type = {item["workflow_type"]: item for item in catalog.json()["items"]}
    assert catalog_by_type["energy.OutageBatchWorkflow"]["display_name"] == (
        "Real-Time Outage Processing"
    )
    assert catalog_by_type["energy.OutageBatchWorkflow"]["latest_run_status"] == "COMPLETED"


@pytest.mark.unit
def test_workflow_list_enriches_connection_sync_display_names() -> None:
    client = _build_rich_workflow_client()
    runs = client.get("/api/v1/workflows", headers={"Authorization": "Bearer tok"})
    assert runs.status_code == 200
    items = runs.json()["items"]
    assert items[0]["display_name"] == "SAP IS-U → Consumer"
    assert items[0]["category"] == "CONNECTION_SYNC"
    assert items[0]["trigger_label"] == "Manual"
    assert items[1]["display_name"] == "Real-Time Outage Processing"
    assert items[1]["category"] == "BUSINESS"
    assert items[1]["trigger_label"] == "Stream"


@pytest.mark.unit
def test_workflow_list_filters_by_business_category() -> None:
    client = _build_rich_workflow_client()
    business_only = client.get(
        "/api/v1/workflows?category=BUSINESS",
        headers={"Authorization": "Bearer tok"},
    )
    assert business_only.status_code == 200
    assert [i["workflow_type"] for i in business_only.json()["items"]] == [
        "energy.OutageBatchWorkflow"
    ]


@pytest.mark.unit
def test_workflow_schedules_enrich_connection_sync_metadata() -> None:
    client = _build_rich_workflow_client()
    schedules = client.get("/api/v1/workflows/schedules", headers={"Authorization": "Bearer tok"})
    assert schedules.status_code == 200
    assert schedules.json()["items"][0]["display_name"] == "SAP IS-U → Consumer"
    assert schedules.json()["items"][0]["category"] == "CONNECTION_SYNC"
