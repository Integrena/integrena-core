"""End-to-end HTTP tests covering all 18 Energy Operations Cockpit endpoints, X.509 certs & Parquet quarantine."""

from __future__ import annotations

import hashlib
import io
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from fastapi.testclient import TestClient

from api import (
    ApiRuntime,
    CertExpiryStatus,
    LiveExtractionProgressDto,
    PipelineStageStatusDto,
    PipelineWithLiveMetricsDto,
    create_app,
)
from api.adapters import ParquetQuarantineQueryAdapter, RepositoryConnectionHealthAdapter
from api.ports import derive_delivery_workflow_id
from config import CellSettings
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageNode,
)
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
)
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    ConnectionCategory,
    DeliveryMode,
    DeliverySourceRefType,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    InboundMeterEvent,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterLifecycleStatus,
    QuarantineReasonCode,
)
from seedwork import DomainError, Result, generate_id
from storage import CompressionCodec
from storage.codecs import StorageCodec
from strace import TraceLineageItemDTO, TraceStatus

from ._fakes import (
    FakeObjectStorage,
    FakePipelineCatalog,
    FakeReplayCoordinator,
    FakeTemporalOps,
    InMemoryOpsStore,
    OidcTestHarness,
)


def _write_self_signed_cert(
    path: Path,
    *,
    days_until_expiry: int,
    cn: str,
    days_before_valid: int = -30,
) -> None:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now + timedelta(days=days_before_valid))
        .not_valid_after(now + timedelta(days=days_until_expiry))
        .sign(key, hashes.SHA256())
    )
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))


def _make_quarantine_parquet_bytes() -> bytes:
    """Build Parquet using exact QUARANTINE_READINGS_SCHEMA column names."""
    table = pa.table(
        {
            "meter_serial": ["M-Q-1", "M-Q-2"],
            "reason_code": [
                QuarantineReasonCode.UNKNOWN_METER_ASSET.value,
                QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value,
            ],
            "reason_detail": ["Meter not found", "Missing offset during fall-back"],
            "remediation_hint": ["", ""],
            "raw_measured_at": ["2026-06-01T00:00:00Z", "2026-06-01T00:15:00Z"],
            "obis_code": ["1-0:1.8.0", "1-0:1.8.0"],
            "raw_value": ["14.2", "15.1"],
            "raw_byte_offset": [128, 256],
            "raw_byte_length": [64, 72],
        }
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _build_full_cockpit_app(
    tmp_path: Path,
) -> tuple[TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator]:
    now = datetime.now(UTC)
    bronze_raw = (
        b"<MeterReadingDocument><Meter>M-100</Meter><Value>42.5</Value></MeterReadingDocument>"
    )
    bronze_sha = hashlib.sha256(bronze_raw).hexdigest()
    gz_raw = StorageCodec.compress(bronze_raw, CompressionCodec.GZIP).unwrap()
    gz_sha = hashlib.sha256(gz_raw).hexdigest()
    batch = BatchManifest(
        id="ig_bat_001",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        correlation_id="corr-mdm-100",
        bronze_uri="bronze/landis/b1.xml",
        bronze_sha256=bronze_sha,
        bronze_bytes=len(bronze_raw),
        silver_uri="silver/landis/b1.parquet",
        quarantine_uri="quarantine/landis/b1.parquet",
        raw_row_count=100,
        valid_row_count=98,
        quarantined_row_count=2,
        duplicate_row_count=0,
        status=BatchStatus.NORMALIZED,
        received_at_utc=now - timedelta(hours=1),
        normalized_at_utc=now - timedelta(minutes=55),
    )
    gz_batch = BatchManifest(
        id="ig_bat_gz",
        hes_vendor="itron",
        hes_endpoint_key="itron-west",
        correlation_id="corr-gz-1",
        bronze_uri="bronze/itron/b2.xml.gz",
        bronze_sha256=gz_sha,
        bronze_bytes=len(gz_raw),
        raw_row_count=10,
        valid_row_count=10,
        quarantined_row_count=0,
        duplicate_row_count=0,
        status=BatchStatus.NORMALIZED,
        received_at_utc=now - timedelta(hours=2),
        normalized_at_utc=now - timedelta(hours=2),
    )
    job = ExtractionJob(
        id="ig_job_001",
        correlation_id="corr-mdm-100",
        temporal_workflow_id="mdm-extract:corr-mdm-100",
        requested_by_system="oracle_mdm",
        range_start_utc=now - timedelta(days=1),
        range_end_utc=now,
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=2,
        completed_slices=1,
        failed_slices=1,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=now - timedelta(hours=2),
    )
    slc = ExtractionSlice(
        id="ig_slc_001",
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        slice_start_utc=now - timedelta(days=1),
        slice_end_utc=now,
        meter_count=500,
        status=ExtractionSliceStatus.FAILED,
        last_error_code="HES_TIMEOUT",
    )
    slc_delivered = ExtractionSlice(
        id="ig_slc_done",
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        slice_start_utc=now - timedelta(days=1),
        slice_end_utc=now,
        meter_count=200,
        status=ExtractionSliceStatus.DELIVERED,
        completed_at_utc=now - timedelta(minutes=10),
    )
    delivery = DeliveryLedgerEntry(
        id="ig_dlv_001",
        idempotency_key="mdm:extract:oracle_mdm:corr-mdm-100:ig_slc_001:ig_bat_001",
        target_system="oracle_mdm",
        transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id=batch.id,
        correlation_id="corr-mdm-100",
        status=DeliveryStatus.FAILED,
        attempt_count=3,
        http_status_code=503,
        external_ack_id="ORACLE-ACK-99",
        payload_sha256=bronze_sha,
        outbound_payload_uri="silver/landis/b1.parquet",
        error_code="MDM_HTTP_503",
        record_count=98,
        created_at_utc=now - timedelta(minutes=30),
        updated_at_utc=now - timedelta(minutes=25),
    )
    delivered_entry = DeliveryLedgerEntry(
        id="ig_dlv_done",
        idempotency_key="mdm:extract:oracle_mdm:done",
        target_system="oracle_mdm",
        transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id=batch.id,
        correlation_id="corr-done",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        http_status_code=200,
        payload_sha256=bronze_sha,
        outbound_payload_uri="silver/landis/b1.parquet",
        record_count=98,
        created_at_utc=now - timedelta(minutes=30),
        updated_at_utc=now - timedelta(minutes=25),
        delivered_at_utc=now - timedelta(minutes=25),
    )
    meter_event = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-out-1",
            meter_serial="M-100",
            hes_vendor="landis_gyr",
            detected_at_utc=now - timedelta(minutes=20),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-7",
            transformer_id="TX-70",
            details_json={"voltage_v": 0.0, "phases": ["A", "B"], "meta": {"code": "3.26.0.85"}},
        )
    ).unwrap()
    meter = MeterAsset(
        id=generate_id(EnergyIdPrefix.METER_ASSET),
        meter_serial="M-100",
        service_point_code="SP-100",
        manufacturer="Landis+Gyr",
        model_code="E650",
        iana_timezone="America/New_York",
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        effective_from_utc=now - timedelta(days=100),
    )
    trace_item = TraceLineageItemDTO(
        trace_id="ig_trc_100",
        correlation_id="corr-mdm-100",
        status=TraceStatus.FAILED,
        primary_layer="DELIVERY",
        created_at=now - timedelta(minutes=25),
        replay_count=0,
    )

    healthy_cert = tmp_path / "healthy.pem"
    warning_cert = tmp_path / "warning.pem"
    critical_cert = tmp_path / "critical.pem"
    expired_cert = tmp_path / "expired.pem"
    future_cert = tmp_path / "future.pem"
    _write_self_signed_cert(healthy_cert, days_until_expiry=90, cn="landis.utility.local")
    _write_self_signed_cert(warning_cert, days_until_expiry=15, cn="itron.utility.local")
    _write_self_signed_cert(critical_cert, days_until_expiry=3, cn="sap.utility.local")
    _write_self_signed_cert(expired_cert, days_until_expiry=-2, cn="legacy.utility.local")
    _write_self_signed_cert(
        future_cert, days_until_expiry=90, days_before_valid=5, cn="future.utility.local"
    )

    storage = FakeObjectStorage(
        {
            batch.bronze_uri: bronze_raw,
            gz_batch.bronze_uri: gz_raw,
            "quarantine/landis/b1.parquet": _make_quarantine_parquet_bytes(),
        }
    )
    ops_store = InMemoryOpsStore(
        batches=(batch, gz_batch),
        jobs=(job,),
        slices=(slc, slc_delivered),
        deliveries=(delivery, delivered_entry),
        meter_events=(meter_event,),
        meters=(meter,),
        traces=(trace_item,),
    )
    temporal_ops = FakeTemporalOps(
        {
            job.temporal_workflow_id: LiveExtractionProgressDto(
                correlation_id=job.correlation_id,
                total_slices=2,
                dispatched_slices=2,
                completed_slices=1,
                failed_slices=1,
                timed_out_slices=0,
            )
        }
    )
    replay_coord = FakeReplayCoordinator()
    pipeline_catalog = FakePipelineCatalog(
        (
            PipelineWithLiveMetricsDto(
                spec=PipelineGraphSpec(
                    pipeline_id="energy.mdm_hes_extract",
                    name="MDM Multi-HES Extract",
                    stages=(
                        PipelineStageNode("bronze", "Bronze Ingress", "INGEST"),
                        PipelineStageNode("silver", "Silver Iceberg", "TRANSFORM"),
                    ),
                    edges=(PipelineEdge("bronze", "silver"),),
                ),
                stage_metrics=(PipelineStageStatusDto("bronze", processed_24h=100, failed_24h=2),),
            ),
        )
    )
    live_states = {"sap-isu": "OPEN"}

    class _StaticConnectionRepo(ConnectionRepositoryPort):
        def __init__(self, items: tuple[ConnectionSpec, ...]) -> None:
            self._items = items

        async def list_connections(self) -> tuple[ConnectionSpec, ...]:
            return self._items

        async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
            return next((c for c in self._items if c.id == connection_id), None)

        async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
            return next((c for c in self._items if c.slug == slug), None)

        async def save_connection(
            self, spec: ConnectionSpec
        ) -> Result[ConnectionSpec, DomainError]:
            return Result.ok(spec)

        async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
            _ = connection_id
            return Result.ok(True)

        async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
            _ = connection_id
            return ()

        async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
            return ()

        async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
            _ = entity_id
            return None

        async def save_entity(
            self, entity: ConnectionEntityConfig
        ) -> Result[ConnectionEntityConfig, DomainError]:
            return Result.ok(entity)

        async def record_entity_sync_progress(
            self,
            *,
            entity_id: str,
            checkpoint_cursor: str | None,
            records_synced_delta: int,
            synced_at_utc: datetime,
        ) -> Result[ConnectionEntityConfig, DomainError]:
            _ = (entity_id, checkpoint_cursor, records_synced_delta, synced_at_utc)
            raise NotImplementedError

        async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
            _ = entity_id
            return Result.ok(True)

    def _conn_spec(
        cid: str,
        name: str,
        vendor: str,
        protocol: ConnectionProtocol,
        url: str,
        cert_name: str,
    ) -> ConnectionSpec:
        return ConnectionSpec(
            id=cid,
            slug=cid,
            name=name,
            category=ConnectionCategory.HES,
            vendor=vendor,
            protocol=protocol,
            endpoint_url=url,
            auth_type=ConnectionAuthType.MTLS,
            mtls_cert_path=cert_name,
            status=ConnectionStatus.ACTIVE,
            created_at_utc=now,
            updated_at_utc=now,
        )

    conn_health = RepositoryConnectionHealthAdapter(
        connection_repo=_StaticConnectionRepo(
            (
                _conn_spec(
                    "lg-east",
                    "Landis+Gyr East",
                    "landis_gyr",
                    ConnectionProtocol.REST,
                    "https://lg.local/api",
                    healthy_cert.name,
                ),
                _conn_spec(
                    "itron-west",
                    "Itron West",
                    "itron",
                    ConnectionProtocol.SOAP,
                    "https://itron.local/soap",
                    warning_cert.name,
                ),
                _conn_spec(
                    "sap-isu",
                    "SAP IS-U",
                    "sap_isu",
                    ConnectionProtocol.REST,
                    "https://sap.local/odata",
                    critical_cert.name,
                ),
                _conn_spec(
                    "legacy-oms",
                    "Legacy OMS",
                    "oms",
                    ConnectionProtocol.REST,
                    "https://oms.local",
                    expired_cert.name,
                ),
                _conn_spec(
                    "future-cert",
                    "Future Cert",
                    "sensus",
                    ConnectionProtocol.REST,
                    "https://future.local",
                    future_cert.name,
                ),
                _conn_spec(
                    "missing-cert",
                    "Missing Cert",
                    "sensus",
                    ConnectionProtocol.REST,
                    "https://sensus.local",
                    "nope.pem",
                ),
            )
        ),
        circuit_state_provider=lambda cid: live_states.get(cid, "CLOSED"),
        allowed_cert_root=tmp_path,
    )
    harness = OidcTestHarness()
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime,
        ops_store=ops_store,
        object_storage=storage,
        replay_coordinator=replay_coord,
        temporal_ops=temporal_ops,
        quarantine_query=ParquetQuarantineQueryAdapter(object_storage=storage),
        pipeline_catalog=pipeline_catalog,
        connection_health=conn_health,
    )
    app = create_app(settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}), runtime=runtime)
    return (TestClient(app), harness, ops_store, temporal_ops, replay_coord)


@pytest.fixture
def cockpit_env(
    tmp_path: Path,
) -> tuple[TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator]:
    return _build_full_cockpit_app(tmp_path)


@pytest.mark.unit
def test_health_overview_returns_24h_completeness_backlog(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    overview = client.get("/api/v1/health/overview", headers=headers)
    assert overview.status_code == 200
    assert overview.json()["interval_completeness_pct"] == 98.18
    assert overview.json()["open_meter_events"] == 1
    assert overview.json()["failed_deliveries_24h"] == 1


@pytest.mark.unit
def test_pipelines_endpoint_returns_topology_live_stage_counts(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    pipelines = client.get("/api/v1/pipelines", headers=headers)
    assert pipelines.status_code == 200
    assert pipelines.json()["items"][0]["pipeline_id"] == "energy.mdm_hes_extract"
    assert pipelines.json()["items"][0]["stages"][0]["processed_24h"] == 100


@pytest.mark.unit
def test_extractions_endpoints_return_filtered_list_live_progress(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    ext_list = client.get(
        "/api/v1/extractions?requested_by_system=oracle_mdm&hes_vendor=landis_gyr",
        headers=headers,
    )
    assert ext_list.status_code == 200
    assert ext_list.json()["total_count"] == 1
    assert len(ext_list.json()["items"]) == 1

    ext_detail = client.get("/api/v1/extractions/ig_job_001", headers=headers)
    assert ext_detail.status_code == 200
    assert ext_detail.json()["live_progress"]["dispatched_slices"] == 2
    assert len(ext_detail.json()["slices"]) == 2


@pytest.mark.unit
def test_batches_endpoints_serve_plain_gzip_bronze_snippets(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    batches = client.get("/api/v1/batches?hes_vendor=landis_gyr", headers=headers)
    assert batches.status_code == 200
    assert batches.json()["total_count"] == 1
    assert batches.json()["items"][0]["is_zero_loss_balanced"] is True

    snippet = client.get(
        "/api/v1/batches/ig_bat_001/raw-snippet?offset=0&length=22", headers=headers
    )
    assert snippet.status_code == 200
    assert snippet.json()["content_utf8"] == "<MeterReadingDocument>"

    gz_snippet = client.get(
        "/api/v1/batches/ig_bat_gz/raw-snippet?offset=0&length=22", headers=headers
    )
    assert gz_snippet.status_code == 200
    assert gz_snippet.json()["content_utf8"] == "<MeterReadingDocument>"


@pytest.mark.unit
def test_batch_quarantine_endpoint_filters_reason_code_enriches_hints(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    quarantine = client.get(
        "/api/v1/batches/ig_bat_001/quarantine?reason_code=UNKNOWN_METER_ASSET",
        headers=headers,
    )
    assert quarantine.status_code == 200
    q_body = quarantine.json()
    assert q_body["total_count"] == 1
    row = q_body["rows"][0]
    assert row["meter_serial"] == "M-Q-1"
    assert row["interval_start_utc"] == "2026-06-01T00:00:00Z"
    assert row["detail"] == "Meter not found"
    assert row["raw_byte_offset"] == 128
    assert row["raw_byte_length"] == 64
    assert "MeterAsset" in row["remediation_hint"]


@pytest.mark.unit
def test_lineage_search_cross_links_correlation_service_point(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    lineage = client.get("/api/v1/lineage/search?q=corr-mdm-100", headers=headers)
    assert lineage.status_code == 200
    l_body = lineage.json()
    assert l_body["diagnosis"]["severity"] == "ERROR"
    assert l_body["extraction_job_id"] == "ig_job_001"
    assert len(l_body["deliveries"]) == 1
    assert len(l_body["traces"]) == 1

    sp_lineage = client.get("/api/v1/lineage/search?q=SP-100", headers=headers)
    assert sp_lineage.status_code == 200
    assert sp_lineage.json()["meter_asset"]["meter_serial"] == "M-100"
    assert len(sp_lineage.json()["meter_event_ids"]) == 1


@pytest.mark.unit
def test_meter_events_deliveries_list_endpoints_apply_filters(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    events = client.get(
        "/api/v1/meter-events?event_category=OUTAGE&feeder_id=FDR-7", headers=headers
    )
    assert events.status_code == 200
    assert events.json()["total_count"] == 1
    assert events.json()["items"][0]["meter_serial"] == "M-100"

    deliveries = client.get("/api/v1/deliveries?target_system=oracle_mdm", headers=headers)
    assert deliveries.status_code == 200
    assert deliveries.json()["total_count"] == 2


@pytest.mark.unit
def test_connections_health_classifies_x509_cert_expiry_thresholds(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    conns = client.get("/api/v1/connections/health", headers=headers)
    assert conns.status_code == 200
    cert_statuses = {item["connection_id"]: item["cert_status"] for item in conns.json()["items"]}
    assert cert_statuses == {
        "lg-east": CertExpiryStatus.HEALTHY.value,
        "itron-west": CertExpiryStatus.WARNING.value,
        "sap-isu": CertExpiryStatus.CRITICAL.value,
        "legacy-oms": CertExpiryStatus.EXPIRED.value,
        "future-cert": CertExpiryStatus.ERROR.value,
        "missing-cert": CertExpiryStatus.ERROR.value,
    }


@pytest.mark.unit
def test_operator_can_preview_replay_reprocess_quarantine_cannot_execute_replay(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, store, temporal_ops, _replay_coord = cockpit_env
    op_headers = {"Authorization": f"Bearer {harness.mint_token('usr_operator')}"}

    preview = client.post(
        "/api/v1/replay/preview",
        headers=op_headers,
        json={
            "target_stage": "STAGE_2_QUARANTINE",
            "target_type": "BATCH",
            "target_id": "ig_bat_001",
            "modified_payload": {"kwh": "13.0"},
        },
    )
    assert preview.status_code == 200
    assert preview.json()["total_record_count"] == 98

    reproc = client.post(
        "/api/v1/batches/ig_bat_001/quarantine/reprocess",
        headers=op_headers,
        json={"reason": "INC-101 registered missing meters"},
    )
    assert reproc.status_code == 202
    assert len(temporal_ops.quarantine_reprocesses) == 1
    assert store.audit_entries[-1].action == "QUARANTINE_REPROCESS"

    denied_exec = client.post(
        "/api/v1/replay/execute",
        headers=op_headers,
        json={
            "target_stage": "STAGE_1_BRONZE_RAW",
            "target_type": "BATCH",
            "target_id": "ig_bat_001",
            "original_trace_id": "ig_trc_100",
            "reason": "INC-102",
        },
    )
    assert denied_exec.status_code == 403


@pytest.mark.unit
def test_replay_endpoints_reject_already_delivered_slice_delivery_409(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal_ops, _replay_coord = cockpit_env
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}

    delivered_slice = client.post(
        "/api/v1/extractions/ig_job_001/slices/ig_slc_done/replay",
        headers=admin_headers,
        json={"reason": "INC-DUP"},
    )
    assert delivered_slice.status_code == 409

    delivered_dlv = client.post(
        "/api/v1/deliveries/ig_dlv_done/replay",
        headers=admin_headers,
        json={"reason": "INC-DUP"},
    )
    assert delivered_dlv.status_code == 409


@pytest.mark.unit
def test_replay_admin_triggers_audited_slice_pipeline_delivery_replays(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, store, temporal_ops, replay_coord = cockpit_env
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}
    auditor_headers = {"Authorization": f"Bearer {harness.mint_token('usr_auditor')}"}

    slice_rep = client.post(
        "/api/v1/extractions/ig_job_001/slices/ig_slc_001/replay",
        headers=admin_headers,
        json={"reason": "INC-103 HES recovered"},
    )
    assert slice_rep.status_code == 202
    assert len(temporal_ops.slice_replays) == 1

    surg_rep = client.post(
        "/api/v1/replay/execute",
        headers=admin_headers,
        json={
            "target_stage": "STAGE_1_BRONZE_RAW",
            "target_type": "BATCH",
            "target_id": "ig_bat_001",
            "original_trace_id": "ig_trc_100",
            "reason": "INC-104 re-normalize",
        },
    )
    assert surg_rep.status_code == 202
    assert surg_rep.json()["audit_log_id"].startswith("ig_aud_")

    deliv_rep_1 = client.post(
        "/api/v1/deliveries/ig_dlv_001/replay",
        headers=admin_headers,
        json={"reason": "INC-105 MDM attempt 1"},
    )
    assert deliv_rep_1.status_code == 202

    deliv_rep_2 = client.post(
        "/api/v1/deliveries/ig_dlv_001/replay",
        headers=admin_headers,
        json={"reason": "INC-105 MDM attempt 2", "idempotency_key": "fixed-idem-key"},
    )
    assert deliv_rep_2.status_code == 202
    assert deliv_rep_2.json()["was_idempotency_hit"] is False
    assert deliv_rep_2.json()["audit_log_id"].startswith("ig_aud_")

    # Idempotent retry persists real NERC CIP audit_log intent and returns persisted audit_log_id
    deliv_rep_2_retry = client.post(
        "/api/v1/deliveries/ig_dlv_001/replay",
        headers=admin_headers,
        json={"reason": "INC-105 MDM attempt 2", "idempotency_key": "fixed-idem-key"},
    )
    assert deliv_rep_2_retry.status_code == 202
    assert deliv_rep_2_retry.json()["was_idempotency_hit"] is True
    assert deliv_rep_2_retry.json()["audit_log_id"].startswith("ig_aud_")
    assert len(replay_coord.executed) == 3

    audit_resp = client.get("/api/v1/audit-log?resource_id=ig_dlv_001", headers=auditor_headers)
    assert audit_resp.status_code == 200
    assert audit_resp.json()["total_count"] == 3
    assert audit_resp.json()["items"][0]["metadata"]["org_unit_id"] == "opco_root"

    all_audit = client.get("/api/v1/audit-log", headers=auditor_headers)
    assert all_audit.json()["total_count"] == 5
    actions = {entry["action"] for entry in all_audit.json()["items"]}
    assert actions == {
        "EXTRACTION_SLICE_REPLAY",
        "REPLAY_EXECUTE",
        "DELIVERY_REPLAY",
    }
    assert len(store.audit_entries) == 5


@pytest.mark.unit
def test_meter_events_endpoint_filters_by_severity(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    matched = client.get("/api/v1/meter-events?severity=FEEDER", headers=viewer_headers)
    assert matched.status_code == 200
    matched_body = matched.json()
    assert matched_body["total_count"] == 1
    assert matched_body["items"][0]["details_json"] == {
        "voltage_v": 0.0,
        "phases": ["A", "B"],
        "meta": {"code": "3.26.0.85"},
    }

    unmatched = client.get("/api/v1/meter-events?severity=SINGLE_METER", headers=viewer_headers)
    assert unmatched.status_code == 200
    assert unmatched.json()["total_count"] == 0


@pytest.mark.unit
def test_meter_events_endpoint_enforces_enum_validation(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    assert (
        client.get("/api/v1/meter-events?event_category=BOGUS", headers=viewer_headers).status_code
        == 422
    )
    assert (
        client.get("/api/v1/meter-events?severity=BOGUS", headers=viewer_headers).status_code == 422
    )


@pytest.mark.unit
def test_meter_events_endpoint_enforces_rbac_denial(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    no_roles_headers = {"Authorization": f"Bearer {harness.mint_token('usr_no_roles')}"}
    assert client.get("/api/v1/meter-events", headers=no_roles_headers).status_code == 403
    unknown_headers = {"Authorization": f"Bearer {harness.mint_token('usr_unprivileged')}"}
    assert client.get("/api/v1/meter-events", headers=unknown_headers).status_code == 401


@pytest.mark.unit
def test_meter_events_endpoint_rejects_inverted_time_range(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    inverted = client.get(
        "/api/v1/meter-events?from_utc=2026-12-09T00:00:00Z&to_utc=2026-12-08T00:00:00Z",
        headers=viewer_headers,
    )
    assert inverted.status_code == 422


@pytest.mark.unit
def test_escalation_delivery_workflow_id_preserves_workflow_id_directly() -> None:
    now = datetime.now(UTC)
    esc_dlv = DeliveryLedgerEntry(
        id="ig_dlv_esc_1",
        idempotency_key="oms:esc:wf-esc-1:feeder:FDR-1:abcd1234",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="FDR-1",
        correlation_id="outage-escalation-sweep:2026-12-08T12:00:00+00:00",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="a" * 64,
        record_count=3,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
    )
    assert (
        derive_delivery_workflow_id(esc_dlv) == "outage-escalation-sweep:2026-12-08T12:00:00+00:00"
    )

    rt_dlv = DeliveryLedgerEntry(
        id="ig_dlv_rt_1",
        idempotency_key="oms:rt:feeder:FDR-1:abcd1234",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="FDR-1",
        correlation_id="batchhash123",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="b" * 64,
        record_count=3,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
    )
    assert derive_delivery_workflow_id(rt_dlv) == "stream-outage_telemetry-batchhash123"

    replay_dlv = DeliveryLedgerEntry(
        id="ig_dlv_replay_1",
        idempotency_key="oms:rt:feeder:FDR-1:replay123",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="FDR-1",
        correlation_id="wf-replay-01J9TEST",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="c" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
    )
    assert derive_delivery_workflow_id(replay_dlv) == "wf-replay-01J9TEST"


@pytest.mark.unit
def test_lineage_diagnosis_reports_healthy_for_resolved_meter_events(
    cockpit_env: tuple[
        TestClient, OidcTestHarness, InMemoryOpsStore, FakeTemporalOps, FakeReplayCoordinator
    ],
) -> None:
    now = datetime.now(UTC)
    resolved_ev = MeterEvent.create(
        external_event_id="ext-res-only-1",
        meter_serial="M-RES-1",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        status=MeterEventStatus.RESOLVED,
        detected_at_utc=now - timedelta(hours=2),
        resolved_at_utc=now - timedelta(hours=1),
    ).unwrap()
    client, harness, store, _temporal, _replay = cockpit_env
    store.meter_events[resolved_ev.id] = resolved_ev
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    resp = client.get("/api/v1/lineage/search?q=M-RES-1", headers=viewer_headers)
    assert resp.status_code == 200
    assert resp.json()["diagnosis"]["severity"] == "HEALTHY"
    assert resp.json()["meter_event_ids"] == [resolved_ev.id]
