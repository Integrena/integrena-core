"""Unit tests for Data Explorer and Connection Webhook error and edge-case branches."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import cast

import pytest

from api.application.data_explorer import (
    GetConnectionEntityRecordDetailQuery,
    GetConnectionEntityRecordDetailUseCase,
    GetDataEntityRecordDetailQuery,
    GetDataEntityRecordDetailUseCase,
    ListConnectionEntityRecordsQuery,
    ListConnectionEntityRecordsUseCase,
    ListDataEntityRecordsQuery,
    ListDataEntityRecordsUseCase,
    _serialize_detail_record,
    _snapshot_source_connection_id,
    resolve_entity_spec,
)
from api.application.webhooks import (
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
)
from api.ports import (
    ConnectionSyncOrchestratorPort,
    DataExplorerEntityKey,
    OpsStorePort,
    PiiVisibilityMode,
    RecordDetailSnapshot,
)
from audit import (
    RawEventAudit,
    RawEventAuditRepositoryPort,
)
from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
)
from energy_ami import (
    SilverQueryFilter,
    SilverQueryPage,
    SilverReadingsQueryPort,
)
from energy_canonical import (
    BatchManifest,
    CanonicalSyncEntityType,
    CommodityType,
    ConnectionCategory,
    Consumer,
    ConsumerType,
    GridTopology,
    MeterAsset,
    MeterHesBinding,
    MeterLifecycleStatus,
    PhaseConfiguration,
    Premise,
    PremiseType,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    ServicePoint,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)
from secret_store import SecretProviderPort
from security import HmacSha256Signer
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError
from storage import (
    ObjectStoragePort,
    StorageLayer,
)
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
    WebhookEventRoute,
)

from ._fakes import InMemoryOpsStore

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


def _make_hes_conn() -> ConnectionSpec:
    return ConnectionSpec.create(
        slug="lg-hes-east",
        name="Landis+Gyr HES East",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.local",
        now_utc=_NOW,
    ).unwrap()


def _make_webhook_entity(conn_id: str) -> ConnectionEntityConfig:
    return ConnectionEntityConfig.create(
        connection_id=conn_id,
        source_entity_name="premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        sync_mode=SyncMode.WEBHOOK,
        now_utc=_NOW,
    ).unwrap()


class _StubWebhookEndpointRepo:
    def __init__(self, endpoint: WebhookEndpoint | None = None) -> None:
        self._endpoint = endpoint

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        if self._endpoint is not None and self._endpoint.endpoint_slug == endpoint_slug:
            return self._endpoint
        return None


def _make_webhook_endpoint(entity_id: str) -> WebhookEndpoint:
    ep = WebhookEndpoint.create(
        endpoint_slug="lg-hes-east",
        name="Landis+Gyr Ingress",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="wh_secret_ref",
        now_utc=_NOW,
    ).unwrap()
    route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref=entity_id,
        now_utc=_NOW,
    ).unwrap()
    return replace(ep, event_routes=(route,))


class _StubConnectionRepo:
    def __init__(
        self,
        conn: ConnectionSpec | None = None,
        entity: ConnectionEntityConfig | None = None,
    ) -> None:
        self._conn = conn
        self._entity = entity

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        if self._conn is not None and self._conn.id == connection_id:
            return self._conn
        return None

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        if self._entity is not None and self._entity.id == entity_id:
            return self._entity
        return None


class _StubSilverQuery:
    def __init__(self, result: Result[SilverQueryPage, DomainError]) -> None:
        self._result = result

    async def query_silver_page(
        self,
        silver_uris: tuple[str, ...],
        query_filter: SilverQueryFilter,
    ) -> Result[SilverQueryPage, DomainError]:
        _ = (silver_uris, query_filter)
        return self._result


class _StubSecretProvider:
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, name: str) -> Result[str, DomainError]:
        if name in self._secrets:
            return Result.ok(self._secrets[name])
        return Result.fail(
            NotFoundError(
                code="SECRET_NOT_FOUND",
                message=f"Secret '{name}' not found",
                remediation_hint="Mount secret",
            )
        )


class _StubRawEventRepo:
    def __init__(self, *, fail_save: DomainError | None = None) -> None:
        self._fail_save = fail_save

    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, event_type, external_dedup_key)
        return None

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, external_dedup_key)
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        if self._fail_save is not None:
            return Result.fail(self._fail_save)
        return Result.ok(event)


class _StubSyncRunRepo:
    def __init__(self, *, fail_on_call: int | None = None) -> None:
        self._fail_on_call = fail_on_call
        self.calls = 0

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.calls += 1
        if self._fail_on_call is not None and self.calls == self._fail_on_call:
            return Result.fail(
                TransientError(
                    code="SYNC_RUN_SAVE_ERROR",
                    message="SyncRun save failed.",
                    remediation_hint="Retry.",
                )
            )
        return Result.ok(run)


class _StubOrchestrator:
    def __init__(self, result: Result[str, DomainError]) -> None:
        self._result = result

    async def trigger_connection_entity_sync(self, **kwargs: object) -> Result[str, DomainError]:
        _ = kwargs
        return self._result


class _StubObjectStorage:
    def __init__(self, result: Result[str, DomainError]) -> None:
        self._result = result

    async def put_partitioned(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        data: bytes,
        extension: str,
        content_type: str,
        partition_date_utc: datetime,
    ) -> Result[str, DomainError]:
        _ = (layer, stream_name, batch_id, data, extension, content_type, partition_date_utc)
        return self._result


def _signed_webhook_cmd(
    *,
    endpoint_slug: str = "lg-hes-east",
    body: bytes,
    secret: str = "super-secret-hmac-key-0123456789",
) -> ReceiveIngressWebhookCommand:
    ts_int = int(_NOW.timestamp())
    sig = (
        HmacSha256Signer()
        .sign(
            secret=secret.encode("utf-8"),
            payload=body,
            timestamp_unix=ts_int,
        )
        .unwrap()
    )
    return ReceiveIngressWebhookCommand(
        endpoint_slug=endpoint_slug,
        raw_body=body,
        headers={
            "X-Integrena-Signature": sig,
            "X-Integrena-Timestamp": str(ts_int),
        },
        query_params={},
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_interval_readings_returns_empty_when_silver_query_missing() -> None:
    uc = ListDataEntityRecordsUseCase(ops_store=InMemoryOpsStore(), silver_query=None)

    res = await uc.execute(
        ListDataEntityRecordsQuery(entity_key=DataExplorerEntityKey.INTERVAL_READINGS)
    )

    assert res.is_ok
    assert res.unwrap().total_count == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_interval_readings_returns_empty_when_connection_repo_missing() -> None:
    silver = _StubSilverQuery(
        Result.fail(TransientError(code="UNUSED", message="unused", remediation_hint="unused"))
    )
    uc = ListDataEntityRecordsUseCase(
        ops_store=InMemoryOpsStore(),
        silver_query=cast("SilverReadingsQueryPort", silver),
        connection_repo=None,
    )

    res = await uc.execute(
        ListDataEntityRecordsQuery(
            entity_key=DataExplorerEntityKey.INTERVAL_READINGS,
            connection_id="ig_con_1",
        )
    )

    assert res.is_ok
    assert res.unwrap().total_count == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_interval_readings_returns_empty_when_connection_not_found() -> None:
    silver = _StubSilverQuery(
        Result.fail(TransientError(code="UNUSED", message="unused", remediation_hint="unused"))
    )
    uc = ListDataEntityRecordsUseCase(
        ops_store=InMemoryOpsStore(),
        silver_query=cast("SilverReadingsQueryPort", silver),
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn=None)),
    )

    res = await uc.execute(
        ListDataEntityRecordsQuery(
            entity_key=DataExplorerEntityKey.INTERVAL_READINGS,
            connection_id="ig_con_missing",
        )
    )

    assert res.is_ok
    assert res.unwrap().total_count == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_interval_readings_returns_empty_on_hes_vendor_mismatch() -> None:
    conn = _make_hes_conn()
    silver = _StubSilverQuery(
        Result.fail(TransientError(code="UNUSED", message="unused", remediation_hint="unused"))
    )
    uc = ListDataEntityRecordsUseCase(
        ops_store=InMemoryOpsStore(),
        silver_query=cast("SilverReadingsQueryPort", silver),
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn=conn)),
    )

    res = await uc.execute(
        ListDataEntityRecordsQuery(
            entity_key=DataExplorerEntityKey.INTERVAL_READINGS,
            connection_id=conn.id,
            hes_vendor="itron",
        )
    )

    assert res.is_ok
    assert res.unwrap().total_count == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_interval_readings_propagates_silver_query_error() -> None:
    batch = (
        BatchManifest.received(
            batch_id="ig_bat_err_1",
            hes_vendor="landis_gyr",
            hes_endpoint_key="ep-1",
            bronze_uri="bronze/lg/1.csv",
            bronze_sha256="a" * 64,
            bronze_bytes=10,
            raw_row_count=1,
            received_at_utc=_NOW,
        )
        .unwrap()
        .mark_processing()
        .unwrap()
        .mark_normalized(
            silver_uri="silver/lg/1.parquet",
            quarantine_uri=None,
            valid_row_count=1,
            quarantined_row_count=0,
            duplicate_row_count=0,
            normalized_at_utc=_NOW,
        )
        .unwrap()
    )
    silver = _StubSilverQuery(
        Result.fail(
            TransientError(
                code="SILVER_QUERY_FAILED",
                message="DuckDB unavailable",
                remediation_hint="Retry",
            )
        )
    )
    uc = ListDataEntityRecordsUseCase(
        ops_store=InMemoryOpsStore(batches=(batch,)),
        silver_query=cast("SilverReadingsQueryPort", silver),
    )

    res = await uc.execute(
        ListDataEntityRecordsQuery(entity_key=DataExplorerEntityKey.INTERVAL_READINGS)
    )

    assert res.is_err
    assert res.unwrap_err().code == "SILVER_QUERY_FAILED"


@pytest.mark.unit
def test_detail_serializers_cover_all_canonical_entity_types() -> None:
    consumer = Consumer.create(
        account_number="ACC-1",
        full_name="Jane Doe",
        consumer_type=ConsumerType.RESIDENTIAL,
        source_connection_id="ig_con_c",
    ).unwrap()
    premise = Premise.create(
        premise_code="PRM-1",
        street_address="100 Main St",
        premise_type=PremiseType.RESIDENTIAL,
        latitude=Decimal("30.1"),
        longitude=Decimal("-97.7"),
        source_connection_id="ig_con_p",
    ).unwrap()
    sp = ServicePoint.create(
        service_point_code="SP-1",
        premise_code="PRM-1",
        commodity_type=CommodityType.ELECTRIC,
        source_connection_id="ig_con_sp",
    ).unwrap()
    meter = MeterAsset(
        id="ig_mtr_1",
        meter_serial="MTR-1",
        iana_timezone="America/Chicago",
        effective_from_utc=_NOW,
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        source_connection_id="ig_con_m",
    )
    binding = MeterHesBinding.create(
        meter_serial="MTR-1",
        hes_vendor="itron",
        hes_endpoint_key="ep-1",
        hes_device_id="dev-1",
        source_connection_id="ig_con_b",
    ).unwrap()
    topo = GridTopology.create(
        service_point_code="SP-1",
        phase_configuration=PhaseConfiguration.A,
        source_connection_id="ig_con_t",
    ).unwrap()
    so = ServiceOrder.create(
        external_order_id="SO-1",
        service_point_id="SP-1",
        order_type=ServiceOrderType.REMOTE_CONNECT,
        status=ServiceOrderStatus.RECEIVED,
        requested_at_utc=_NOW,
        source_connection_id="ig_con_so",
    ).unwrap()
    wo = WorkOrder.create(
        external_work_order_id="WO-1",
        service_point_id="SP-1",
        work_type="INSPECT",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.NORMAL,
        created_at_utc=_NOW,
        source_connection_id="ig_con_wo",
    ).unwrap()

    cases = [
        (
            DataExplorerEntityKey.CONSUMERS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.CONSUMERS,
                record_id=consumer.id,
                consumer=consumer,
            ),
            "ig_con_c",
        ),
        (
            DataExplorerEntityKey.PREMISES,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.PREMISES,
                record_id=premise.id,
                premise=premise,
            ),
            "ig_con_p",
        ),
        (
            DataExplorerEntityKey.SERVICE_POINTS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.SERVICE_POINTS,
                record_id=sp.id,
                service_point=sp,
            ),
            "ig_con_sp",
        ),
        (
            DataExplorerEntityKey.METER_ASSETS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.METER_ASSETS,
                record_id=meter.id,
                meter_asset=meter,
            ),
            "ig_con_m",
        ),
        (
            DataExplorerEntityKey.METER_HES_BINDINGS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.METER_HES_BINDINGS,
                record_id=binding.id,
                hes_binding=binding,
            ),
            "ig_con_b",
        ),
        (
            DataExplorerEntityKey.GRID_TOPOLOGY,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.GRID_TOPOLOGY,
                record_id=topo.id,
                grid_topology=topo,
            ),
            "ig_con_t",
        ),
        (
            DataExplorerEntityKey.SERVICE_ORDERS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.SERVICE_ORDERS,
                record_id=so.id,
                service_order=so,
            ),
            "ig_con_so",
        ),
        (
            DataExplorerEntityKey.WORK_ORDERS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.WORK_ORDERS,
                record_id=wo.id,
                work_order=wo,
            ),
            "ig_con_wo",
        ),
    ]
    for key, snap, expected_conn in cases:
        spec = resolve_entity_spec(key)
        assert spec is not None
        assert _snapshot_source_connection_id(spec, snap) == expected_conn
        row = _serialize_detail_record(spec, snap, visibility_mode=PiiVisibilityMode.MASKED)
        assert len(row.fields) > 0

    empty_spec = resolve_entity_spec(DataExplorerEntityKey.PREMISES)
    assert empty_spec is not None
    empty_snap = RecordDetailSnapshot(
        entity_type=DataExplorerEntityKey.PREMISES,
        record_id="missing",
    )
    assert _snapshot_source_connection_id(empty_spec, empty_snap) is None
    assert (
        _serialize_detail_record(
            empty_spec, empty_snap, visibility_mode=PiiVisibilityMode.MASKED
        ).fields
        == ()
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_entity_records_use_cases_resolve_target_when_omitted() -> None:
    conn = _make_hes_conn()
    entity = _make_webhook_entity(conn.id)
    premise = Premise.create(
        premise_code="PRM-SCOPED",
        source_connection_id=conn.id,
    ).unwrap()
    ops_store = InMemoryOpsStore(premises=(premise,))
    conn_repo = cast("ConnectionRepositoryPort", _StubConnectionRepo(conn=conn, entity=entity))

    list_uc = ListConnectionEntityRecordsUseCase(
        ops_store=cast("OpsStorePort", ops_store),
        connection_repo=conn_repo,
    )
    list_res = await list_uc.execute(
        ListConnectionEntityRecordsQuery(connection_id=conn.id, entity_id=entity.id)
    )
    assert list_res.is_ok
    assert list_res.unwrap().total_count == 1

    missing_list_res = await list_uc.execute(
        ListConnectionEntityRecordsQuery(connection_id="ig_con_missing", entity_id=entity.id)
    )
    assert missing_list_res.is_err

    detail_uc = GetConnectionEntityRecordDetailUseCase(
        ops_store=cast("OpsStorePort", ops_store),
        connection_repo=conn_repo,
    )
    detail_res = await detail_uc.execute(
        GetConnectionEntityRecordDetailQuery(
            connection_id=conn.id,
            entity_id=entity.id,
            record_id=premise.id,
        )
    )
    assert detail_res.is_ok

    missing_detail_res = await detail_uc.execute(
        GetConnectionEntityRecordDetailQuery(
            connection_id="ig_con_missing",
            entity_id=entity.id,
            record_id=premise.id,
        )
    )
    assert missing_detail_res.is_err


@pytest.mark.unit
@pytest.mark.asyncio
async def test_get_data_entity_detail_requires_operator_for_unmasked_pii() -> None:
    premise = Premise.create(premise_code="PRM-PII", street_address="500 Secret Ave").unwrap()
    uc = GetDataEntityRecordDetailUseCase(ops_store=InMemoryOpsStore(premises=(premise,)))

    res = await uc.execute(
        GetDataEntityRecordDetailQuery(
            entity_key=DataExplorerEntityKey.PREMISES,
            record_id=premise.id,
            visibility_mode=PiiVisibilityMode.UNMASKED,
        ),
        operator=None,
    )

    assert res.is_err
    assert res.unwrap_err().code == "PII_AUDIT_OPERATOR_REQUIRED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_rejects_missing_runtime_wiring() -> None:
    uc_unwired = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=None,
        raw_event_repo=None,
        clock=lambda: _NOW,
    )
    res_unwired = await uc_unwired.execute(
        ReceiveIngressWebhookCommand("lg-hes-east", b"{}", {}, {})
    )
    assert res_unwired.unwrap_err().code == "INGRESS_GATEWAY_UNAVAILABLE"

    uc_missing = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(None)),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _StubRawEventRepo()),
        clock=lambda: _NOW,
    )
    res_missing = await uc_missing.execute(
        ReceiveIngressWebhookCommand("missing-slug", b"{}", {}, {})
    )
    assert res_missing.unwrap_err().code == "WEBHOOK_ENDPOINT_NOT_FOUND"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_rejects_missing_raw_event_repo() -> None:
    conn = _make_hes_conn()
    entity = _make_webhook_entity(conn.id)
    ep = _make_webhook_endpoint(entity.id)
    uc = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(ep)),
        raw_event_repo=None,
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubSyncRunRepo()),
        sync_orchestrator=cast("ConnectionSyncOrchestratorPort", _StubOrchestrator(Result.ok("w"))),
        secret_provider=cast(
            "SecretProviderPort",
            _StubSecretProvider({"wh_secret_ref": "super-secret-hmac-key-0123456789"}),
        ),
        clock=lambda: _NOW,
    )
    cmd = _signed_webhook_cmd(body=b'{"premise_code":"P1"}')

    res = await uc.execute(cmd)

    assert res.unwrap_err().code == "INGRESS_GATEWAY_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_rejects_malformed_json_payloads() -> None:
    conn = _make_hes_conn()
    entity = _make_webhook_entity(conn.id)
    ep = _make_webhook_endpoint(entity.id)
    uc = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(ep)),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _StubRawEventRepo()),
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubSyncRunRepo()),
        sync_orchestrator=cast("ConnectionSyncOrchestratorPort", _StubOrchestrator(Result.ok("w"))),
        secret_provider=cast(
            "SecretProviderPort",
            _StubSecretProvider({"wh_secret_ref": "super-secret-hmac-key-0123456789"}),
        ),
        clock=lambda: _NOW,
    )
    bad_json = _signed_webhook_cmd(body=b"{not-json")
    assert (await uc.execute(bad_json)).unwrap_err().code == "INVALID_WEBHOOK_PAYLOAD"

    scalar_json = _signed_webhook_cmd(body=b"123")
    assert (await uc.execute(scalar_json)).unwrap_err().code == "INVALID_WEBHOOK_PAYLOAD"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_handles_array_payload_spill_errors() -> None:
    conn = _make_hes_conn()
    entity = _make_webhook_entity(conn.id)
    ep = _make_webhook_endpoint(entity.id)
    secrets = cast(
        "SecretProviderPort",
        _StubSecretProvider({"wh_secret_ref": "super-secret-hmac-key-0123456789"}),
    )

    uc_array = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(ep)),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _StubRawEventRepo()),
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubSyncRunRepo()),
        sync_orchestrator=cast(
            "ConnectionSyncOrchestratorPort", _StubOrchestrator(Result.ok("w1"))
        ),
        secret_provider=secrets,
        clock=lambda: _NOW,
    )
    arr_cmd = _signed_webhook_cmd(body=b'[{"premise_code":"P1"}]')
    arr_res = await uc_array.execute(arr_cmd)
    assert arr_res.is_ok
    assert arr_res.unwrap().records_accepted == 1

    large_body = b'{"records":[{"blob":"' + (b"x" * 110_000) + b'"}]}'
    large_cmd = _signed_webhook_cmd(body=large_body)
    assert (
        await uc_array.execute(large_cmd)
    ).unwrap_err().code == "INGRESS_OBJECT_STORAGE_UNAVAILABLE"

    uc_spill_fail = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(ep)),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _StubRawEventRepo()),
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubSyncRunRepo()),
        sync_orchestrator=cast(
            "ConnectionSyncOrchestratorPort", _StubOrchestrator(Result.ok("w1"))
        ),
        object_storage=cast(
            "ObjectStoragePort",
            _StubObjectStorage(
                Result.fail(
                    TransientError(
                        code="S3_WRITE_FAILED",
                        message="S3 unavailable",
                        remediation_hint="Retry",
                    )
                )
            ),
        ),
        secret_provider=secrets,
        clock=lambda: _NOW,
    )
    assert (await uc_spill_fail.execute(large_cmd)).unwrap_err().code == "S3_WRITE_FAILED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_propagates_storage_orchestrator_failures() -> None:
    conn = _make_hes_conn()
    entity = _make_webhook_entity(conn.id)
    ep = _make_webhook_endpoint(entity.id)
    secrets = cast(
        "SecretProviderPort",
        _StubSecretProvider({"wh_secret_ref": "super-secret-hmac-key-0123456789"}),
    )
    cmd = _signed_webhook_cmd(body=b'{"premise_code":"P1"}')

    uc_raw_fail = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(ep)),
        raw_event_repo=cast(
            "RawEventAuditRepositoryPort",
            _StubRawEventRepo(
                fail_save=ValidationError(
                    code="RAW_SAVE_ERR", message="Raw save failed", remediation_hint="Fix"
                )
            ),
        ),
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubSyncRunRepo()),
        sync_orchestrator=cast(
            "ConnectionSyncOrchestratorPort", _StubOrchestrator(Result.ok("w1"))
        ),
        secret_provider=secrets,
        clock=lambda: _NOW,
    )
    assert (await uc_raw_fail.execute(cmd)).unwrap_err().code == "RAW_SAVE_ERR"

    uc_run_fail = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(ep)),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _StubRawEventRepo()),
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubSyncRunRepo(fail_on_call=1)),
        sync_orchestrator=cast(
            "ConnectionSyncOrchestratorPort", _StubOrchestrator(Result.ok("w1"))
        ),
        secret_provider=secrets,
        clock=lambda: _NOW,
    )
    assert (await uc_run_fail.execute(cmd)).unwrap_err().code == "SYNC_RUN_SAVE_ERROR"

    uc_orch_fail = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(ep)),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _StubRawEventRepo()),
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubSyncRunRepo(fail_on_call=2)),
        sync_orchestrator=cast(
            "ConnectionSyncOrchestratorPort",
            _StubOrchestrator(
                Result.fail(
                    TransientError(
                        code="TEMPORAL_DOWN",
                        message="Temporal unreachable",
                        remediation_hint="Retry",
                    )
                )
            ),
        ),
        secret_provider=secrets,
        clock=lambda: _NOW,
    )
    assert (await uc_orch_fail.execute(cmd)).unwrap_err().code == "TEMPORAL_DOWN"

    uc_wf_save_fail = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(ep)),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _StubRawEventRepo()),
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubSyncRunRepo(fail_on_call=2)),
        sync_orchestrator=cast(
            "ConnectionSyncOrchestratorPort", _StubOrchestrator(Result.ok("w2"))
        ),
        secret_provider=secrets,
        clock=lambda: _NOW,
    )
    assert (await uc_wf_save_fail.execute(cmd)).unwrap_err().code == "SYNC_RUN_SAVE_ERROR"
