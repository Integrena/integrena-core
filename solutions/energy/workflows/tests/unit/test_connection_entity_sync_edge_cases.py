"""Unit tests for ConnectionEntitySyncActivities error, Claim-Check, and webhook edge cases."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from typing import cast

import pytest
from temporalio.exceptions import ApplicationError

from audit import (
    RawEventAudit,
    RawEventAuditRepositoryPort,
)
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
    SyncStrategy,
    SyncTriggerType,
)
from energy_canonical import (
    CanonicalSyncEntityType,
    ConnectionCategory,
)
from energy_connectors.discovery import (
    EntityBatchPage,
    EntityDiscoveryPort,
)
from energy_workflows.activities.connection_entity_sync_activities import (
    ConnectionEntitySyncActivities,
    _parse_sync_strategy,
    _parse_trigger_type,
)
from energy_workflows.activities.ingestors import (
    EntityRecordIngestorPort,
    EntityRecordIngestorRegistry,
)
from energy_workflows.contracts import ConnectionEntitySyncInput
from seedwork import DomainError, JsonDict, Result, TransientError, ValidationError
from storage import (
    ObjectStoragePort,
    StorageLayer,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


def _make_conn(auth_type: ConnectionAuthType = ConnectionAuthType.NONE) -> ConnectionSpec:
    return ConnectionSpec.create(
        slug="sap-cis-prod",
        name="SAP CIS",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.local",
        auth_type=auth_type,
        secret_ref="sap_key" if auth_type is ConnectionAuthType.API_KEY else None,
        now_utc=_NOW,
    ).unwrap()


def _make_entity(conn_id: str) -> ConnectionEntityConfig:
    return ConnectionEntityConfig.create(
        connection_id=conn_id,
        source_entity_name="premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        now_utc=_NOW,
    ).unwrap()


class _FakeConnectionRepo:
    def __init__(self, conn: ConnectionSpec, entity: ConnectionEntityConfig) -> None:
        self._conn = conn
        self._entity = entity
        self.fail_progress: DomainError | None = None

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._conn if connection_id == self._conn.id else None

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return self._entity if entity_id == self._entity.id else None

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        _ = (entity_id, checkpoint_cursor, records_synced_delta, synced_at_utc)
        if self.fail_progress is not None:
            return Result.fail(self.fail_progress)
        return Result.ok(self._entity)


class _FakeSyncRunRepo:
    def __init__(self, *, fail_save: DomainError | None = None) -> None:
        self.runs: dict[str, SyncRun] = {}
        self.fail_save = fail_save

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return self.runs.get(run_id)

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        if self.fail_save is not None:
            return Result.fail(self.fail_save)
        self.runs[run.id] = run
        return Result.ok(run)


class _FakeRawEventRepo:
    def __init__(
        self,
        events: dict[str, RawEventAudit] | None = None,
        *,
        fail_save: DomainError | None = None,
    ) -> None:
        self.events = dict(events or {})
        self.fail_save = fail_save

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return self.events.get(event_id)

    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, event_type, external_dedup_key)
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        if self.fail_save is not None:
            return Result.fail(self.fail_save)
        self.events[event.id] = event
        return Result.ok(event)


class _FakeObjectStorage:
    def __init__(
        self,
        *,
        get_result: Result[bytes, DomainError] | None = None,
        put_result: Result[str, DomainError] | None = None,
    ) -> None:
        self._get_result = get_result or Result.ok(b"{}")
        self._put_result = put_result or Result.ok("s3://bucket/claim.json")

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        _ = uri
        return self._get_result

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
        return self._put_result


class _FakeDiscovery:
    def __init__(self, page: EntityBatchPage | None = None) -> None:
        self._page = page or EntityBatchPage(entity_name="premises", records=())

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]:
        _ = (endpoint_url, entity_name, cursor, headers)
        return Result.ok(self._page)


class _StubIngestor:
    def __init__(self, *, fail_error: DomainError | None = None) -> None:
        self._fail_error = fail_error
        self.seen: list[JsonDict] = []

    @property
    def entity_type(self) -> CanonicalSyncEntityType:
        return CanonicalSyncEntityType.PREMISE

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[None, DomainError]:
        _ = (correlation_id, now_utc, source_connection_id, source_event_id)
        if self._fail_error is not None:
            return Result.fail(self._fail_error)
        self.seen.append(record)
        return Result.ok(None)


def _build_activities(
    *,
    conn: ConnectionSpec | None = None,
    sync_runs: _FakeSyncRunRepo | None = None,
    raw_events: _FakeRawEventRepo | None = None,
    object_storage: _FakeObjectStorage | None = None,
    discovery: _FakeDiscovery | None = None,
    ingestor: _StubIngestor | None = None,
) -> tuple[
    ConnectionEntitySyncActivities, ConnectionSpec, ConnectionEntityConfig, _FakeSyncRunRepo
]:
    resolved_conn = conn or _make_conn()
    entity = _make_entity(resolved_conn.id)
    run_repo = sync_runs or _FakeSyncRunRepo()
    registry = EntityRecordIngestorRegistry(
        (cast("EntityRecordIngestorPort", ingestor or _StubIngestor()),)
    )
    activities = ConnectionEntitySyncActivities(
        connection_repo=cast(
            "ConnectionRepositoryPort", _FakeConnectionRepo(resolved_conn, entity)
        ),
        sync_run_repo=cast("SyncRunRepositoryPort", run_repo),
        discovery_connector=cast("EntityDiscoveryPort", discovery or _FakeDiscovery()),
        ingestor_registry=registry,
        raw_event_repo=cast("RawEventAuditRepositoryPort", raw_events) if raw_events else None,
        object_storage=cast("ObjectStoragePort", object_storage) if object_storage else None,
        clock=lambda: _NOW,
    )
    return activities, resolved_conn, entity, run_repo


@pytest.mark.unit
def test_parse_sync_trigger_strategy_fallbacks() -> None:
    assert _parse_trigger_type("UNKNOWN") is SyncTriggerType.MANUAL
    assert (
        _parse_sync_strategy("FULL_REFRESH", SyncStrategy.INCREMENTAL) is SyncStrategy.FULL_REFRESH
    )
    assert _parse_sync_strategy("BOGUS", SyncStrategy.INCREMENTAL) is SyncStrategy.INCREMENTAL


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_fails_when_raw_event_repo_missing() -> None:
    activities, conn, entity, _ = _build_activities(raw_events=None)
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.WEBHOOK.value,
        correlation_id="corr-1",
        raw_event_audit_id="ig_raw_missing",
    )

    with pytest.raises(ApplicationError, match="RawEventAuditRepositoryPort"):
        await activities.execute_connection_entity_sync(cmd)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_fails_when_raw_event_missing() -> None:
    activities, conn, entity, _ = _build_activities(raw_events=_FakeRawEventRepo())
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.WEBHOOK.value,
        correlation_id="corr-1",
        raw_event_audit_id="ig_raw_404",
    )

    with pytest.raises(ApplicationError, match="was not found"):
        await activities.execute_connection_entity_sync(cmd)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_spilled_payload_requires_object_storage() -> None:
    raw = RawEventAudit.received(
        source_system="sap-cis-prod",
        event_type="PREMISE",
        payload_sha256="a" * 64,
        payload_bytes=999999,
        received_at_utc=_NOW,
        bronze_uri="s3://bucket/claim.json",
    ).unwrap()
    activities, conn, entity, _ = _build_activities(
        raw_events=_FakeRawEventRepo({raw.id: raw}),
        object_storage=None,
    )
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.WEBHOOK.value,
        correlation_id="corr-1",
        raw_event_audit_id=raw.id,
    )

    with pytest.raises(ApplicationError, match="ObjectStoragePort"):
        await activities.execute_connection_entity_sync(cmd)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_spilled_payload_rejects_corrupt_json() -> None:
    raw = RawEventAudit.received(
        source_system="sap-cis-prod",
        event_type="PREMISE",
        payload_sha256="b" * 64,
        payload_bytes=12,
        received_at_utc=_NOW,
        bronze_uri="s3://bucket/corrupt.json",
    ).unwrap()
    activities, conn, entity, _ = _build_activities(
        raw_events=_FakeRawEventRepo({raw.id: raw}),
        object_storage=_FakeObjectStorage(get_result=Result.ok(b"{not-json")),
    )
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.WEBHOOK.value,
        correlation_id="corr-1",
        raw_event_audit_id=raw.id,
    )

    with pytest.raises(ApplicationError, match="invalid UTF-8 or JSON"):
        await activities.execute_connection_entity_sync(cmd)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_spilled_payload_rejects_scalar_json() -> None:
    raw = RawEventAudit.received(
        source_system="sap-cis-prod",
        event_type="PREMISE",
        payload_sha256="c" * 64,
        payload_bytes=5,
        received_at_utc=_NOW,
        bronze_uri="s3://bucket/scalar.json",
    ).unwrap()
    activities, conn, entity, _ = _build_activities(
        raw_events=_FakeRawEventRepo({raw.id: raw}),
        object_storage=_FakeObjectStorage(get_result=Result.ok(b'"hello"')),
    )
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.WEBHOOK.value,
        correlation_id="corr-1",
        raw_event_audit_id=raw.id,
    )

    with pytest.raises(ApplicationError, match="JSON object or array"):
        await activities.execute_connection_entity_sync(cmd)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_spilled_payload_handles_storage_non_retryable_error() -> None:
    raw = RawEventAudit.received(
        source_system="sap-cis-prod",
        event_type="PREMISE",
        payload_sha256="d" * 64,
        payload_bytes=5,
        received_at_utc=_NOW,
        bronze_uri="s3://bucket/missing.json",
    ).unwrap()
    err = ValidationError(
        code="BAD_STORAGE_KEY",
        message="Invalid storage URI",
        remediation_hint="Fix URI",
    )
    activities, conn, entity, _ = _build_activities(
        raw_events=_FakeRawEventRepo({raw.id: raw}),
        object_storage=_FakeObjectStorage(get_result=Result.fail(err)),
    )
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.WEBHOOK.value,
        correlation_id="corr-1",
        raw_event_audit_id=raw.id,
    )

    with pytest.raises(ApplicationError, match="Invalid storage URI"):
        await activities.execute_connection_entity_sync(cmd)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_counts_non_dict_record_items_as_failed() -> None:
    raw = RawEventAudit.received(
        source_system="sap-cis-prod",
        event_type="PREMISE",
        payload_sha256="e" * 64,
        payload_bytes=40,
        received_at_utc=_NOW,
        request_payload_json={"records": [{"premise_code": "P-1"}, "bad-item"]},
    ).unwrap()
    activities, conn, entity, _ = _build_activities(
        raw_events=_FakeRawEventRepo({raw.id: raw}),
    )
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.WEBHOOK.value,
        correlation_id="corr-1",
        raw_event_audit_id=raw.id,
    )

    outcome = await activities.execute_connection_entity_sync(cmd)

    assert outcome.status == SyncRunStatus.PARTIAL.value
    assert outcome.records_fetched == 2
    assert outcome.records_synced == 1
    assert outcome.records_failed == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_ingests_single_object_payload_without_records_wrapper() -> None:
    payload_bytes = b'{"premise_code":"P-9"}'
    raw = RawEventAudit.received(
        source_system="sap-cis-prod",
        event_type="PREMISE",
        payload_sha256=hashlib.sha256(payload_bytes).hexdigest(),
        payload_bytes=len(payload_bytes),
        received_at_utc=_NOW,
        request_payload_json={"premise_code": "P-9"},
    ).unwrap()
    ingestor = _StubIngestor()
    activities, conn, entity, _ = _build_activities(
        raw_events=_FakeRawEventRepo({raw.id: raw}),
        ingestor=ingestor,
    )
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.WEBHOOK.value,
        correlation_id="corr-1",
        raw_event_audit_id=raw.id,
    )

    outcome = await activities.execute_connection_entity_sync(cmd)

    assert outcome.status == SyncRunStatus.COMPLETED.value
    assert outcome.records_synced == 1
    assert ingestor.seen == [{"premise_code": "P-9"}]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_pull_sync_raises_retryable_when_auth_secret_provider_missing() -> None:
    conn = _make_conn(auth_type=ConnectionAuthType.API_KEY)
    activities, conn, entity, _ = _build_activities(conn=conn)
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.MANUAL.value,
        correlation_id="corr-auth",
    )

    with pytest.raises(ApplicationError, match="SECRET_STORE_UNAVAILABLE"):
        await activities.execute_connection_entity_sync(cmd)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_pull_sync_returns_failed_outcome_on_non_retryable_auth_error() -> None:
    conn = replace(_make_conn(auth_type=ConnectionAuthType.API_KEY), secret_ref=None)
    activities, conn, entity, _ = _build_activities(conn=conn)
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.MANUAL.value,
        correlation_id="corr-auth-nonretry",
    )

    outcome = await activities.execute_connection_entity_sync(cmd)

    assert outcome.status == SyncRunStatus.FAILED.value
    assert outcome.error_detail is not None


@pytest.mark.unit
@pytest.mark.asyncio
async def test_pull_sync_raises_on_retryable_ingestor_error() -> None:
    retryable = TransientError(
        code="DB_DEADLOCK",
        message="Deadlock detected",
        remediation_hint="Retry",
    )
    activities, conn, entity, _ = _build_activities(
        discovery=_FakeDiscovery(
            EntityBatchPage(entity_name="premises", records=({"premise_code": "P-1"},))
        ),
        ingestor=_StubIngestor(fail_error=retryable),
    )
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.MANUAL.value,
        correlation_id="corr-retry",
    )

    with pytest.raises(ApplicationError, match="Deadlock detected"):
        await activities.execute_connection_entity_sync(cmd)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_pull_sync_fails_non_retryably_when_raw_event_save_fails() -> None:
    save_err = ValidationError(
        code="RAW_SAVE_INVALID",
        message="Raw event rejected",
        remediation_hint="Fix",
    )
    activities, conn, entity, _ = _build_activities(
        discovery=_FakeDiscovery(
            EntityBatchPage(entity_name="premises", records=({"premise_code": "P-1"},))
        ),
        raw_events=_FakeRawEventRepo(fail_save=save_err),
    )
    cmd = ConnectionEntitySyncInput(
        connection_id=conn.id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.MANUAL.value,
        correlation_id="corr-raw-err",
    )

    with pytest.raises(ApplicationError, match="Raw event rejected"):
        await activities.execute_connection_entity_sync(cmd)
