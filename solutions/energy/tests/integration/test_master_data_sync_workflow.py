"""Unit & workflow tests for MasterDataSyncActivities and MasterDataSyncWorkflow."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from temporalio.exceptions import ApplicationError

from canonical import (
    CanonicalSyncEntityType,
    ConnectionAuthType,
    ConnectionCategory,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    DomainError,
    JsonDict,
    RawEventAudit,
    Result,
    SyncMode,
    SyncRun,
    SyncRunStatus,
    SyncTriggerType,
)
from connectors.discovery import DiscoveredEntitySchema, EntityBatchPage
from energy.activities import MasterDataSyncActivities
from energy.contracts import MasterDataSyncInput

from .._fakes import (
    InMemoryMeterAssetRepo,
    InMemoryServiceOrderRepo,
    InMemoryWorkOrderRepo,
)


class _InMemoryConnectionRepo:
    def __init__(self) -> None:
        self.connections: dict[str, ConnectionSpec] = {}
        self.entities: dict[str, ConnectionEntityConfig] = {}

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return tuple(self.connections.values())

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self.connections.get(connection_id)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return next((c for c in self.connections.values() if c.slug == slug), None)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        self.connections[spec.id] = spec
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.connections.pop(connection_id, None) is not None)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        return tuple(e for e in self.entities.values() if e.connection_id == connection_id)

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return tuple(self.entities.values())

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return self.entities.get(entity_id)

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        self.entities[entity.id] = entity
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        existing = self.entities.get(entity_id)
        if existing is None:
            return Result.fail(
                DomainError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"Entity '{entity_id}' not found",
                    remediation_hint="Save entity first",
                )
            )
        updated = replace(
            existing,
            checkpoint_cursor=checkpoint_cursor,
            total_records_synced=existing.total_records_synced + max(0, records_synced_delta),
            last_synced_at_utc=synced_at_utc,
            updated_at_utc=synced_at_utc,
        )
        self.entities[entity_id] = updated
        return Result.ok(updated)

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.entities.pop(entity_id, None) is not None)


class _InMemoryRawEventRepo:
    def __init__(self) -> None:
        self._events: dict[str, RawEventAudit] = {}

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return self._events.get(event_id)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return next((e for e in self._events.values() if e.payload_sha256 == payload_sha256), None)

    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, event_type, external_dedup_key)
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self._events[event.id] = event
        return Result.ok(event)

    def seed_webhook_records(self, records: tuple[JsonDict, ...]) -> str:
        ev = RawEventAudit.received(
            source_system="sap-webhook",
            event_type="webhook.test",
            payload_sha256=hashlib.sha256(str(records).encode()).hexdigest(),
            payload_bytes=128,
            received_at_utc=datetime.now(UTC),
            correlation_id="corr-wh",
            http_status_code=202,
            request_payload_json={"records": list(records)},
        ).unwrap()
        self._events[ev.id] = ev
        return ev.id


class _FakeSecretProvider:
    def __init__(self, values: dict[str, str]) -> None:
        self._values = values

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        if secret_ref not in self._values:
            return Result.fail(
                DomainError(
                    code="SECRET_NOT_FOUND",
                    message=f"Secret '{secret_ref}' missing",
                    remediation_hint="Provision secret",
                )
            )
        return Result.ok(self._values[secret_ref])


class _InMemorySyncRunRepo:
    def __init__(self) -> None:
        self.runs: dict[str, SyncRun] = {}

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return self.runs.get(run_id)

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.runs[run.id] = run
        return Result.ok(run)

    async def list_runs_by_connection(
        self, connection_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        _ = connection_id
        return tuple(list(self.runs.values())[offset : offset + limit])

    async def count_runs_by_connection(self, connection_id: str) -> int:
        _ = connection_id
        return len(self.runs)


class _StubDiscoveryConnector:
    def __init__(self, page: EntityBatchPage) -> None:
        self._page = page
        self.last_headers: Mapping[str, str] | None = None

    async def test_connection(
        self, endpoint_url: str, *, headers: Mapping[str, str] | None = None
    ) -> Result[str, DomainError]:
        _ = endpoint_url
        self.last_headers = headers
        return Result.ok("HTTP 200 OK")

    async def discover_entities(
        self, endpoint_url: str, *, vendor: str, headers: Mapping[str, str] | None = None
    ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
        _ = (endpoint_url, vendor)
        self.last_headers = headers
        return Result.ok(())

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]:
        _ = (endpoint_url, entity_name, cursor)
        self.last_headers = headers
        return Result.ok(self._page)


@pytest.mark.unit
async def test_master_data_sync_activity_syncs_meter_assets_and_advances_cursor() -> None:
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    meter_repo = InMemoryMeterAssetRepo()
    so_repo = InMemoryServiceOrderRepo()
    wo_repo = InMemoryWorkOrderRepo()

    conn = ConnectionSpec.create(
        slug="sap-isu-local",
        name="SAP IS-U Local",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/enterprise",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref="sap_api_key",
    ).unwrap()
    await conn_repo.save_connection(conn)

    entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="MeterAssets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    await conn_repo.save_entity(entity)

    discovery = _StubDiscoveryConnector(
        EntityBatchPage(
            entity_name="MeterAssets",
            records=(
                {
                    "meter_serial": "LG-SYNC-001",
                    "service_point_id": "SP-SYNC-01",
                    "hes_vendor": "landis_gyr",
                    "hes_endpoint_key": "lg-west-01",
                    "meter_timezone": "America/Chicago",
                    "ct_pt_multiplier": 1.0,
                },
            ),
            next_cursor="2026-12-09T12:00:00+00:00",
        )
    )
    activities = MasterDataSyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=discovery,
        meter_asset_repo=meter_repo,
        service_order_repo=so_repo,
        work_order_repo=wo_repo,
        secret_provider=_FakeSecretProvider({"sap_api_key": "key-xyz"}),
    )

    outcome = await activities.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.MANUAL.value,
            correlation_id="corr-sync-meter-1",
        )
    )

    assert outcome.status == SyncRunStatus.COMPLETED.value
    assert discovery.last_headers == {"X-API-Key": "key-xyz"}
    assert outcome.records_fetched == 1
    assert outcome.records_synced == 1
    assert outcome.records_failed == 0
    assert outcome.next_cursor == "2026-12-09T12:00:00+00:00"
    assert await meter_repo.get_current_by_serial("LG-SYNC-001") is not None
    updated_entity = await conn_repo.get_entity_by_id(entity.id)
    assert updated_entity is not None
    assert updated_entity.total_records_synced == 1
    assert updated_entity.checkpoint_cursor == "2026-12-09T12:00:00+00:00"


@pytest.mark.unit
async def test_master_data_sync_activity_ingests_claim_check_webhook_orders() -> None:
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    raw_repo = _InMemoryRawEventRepo()
    meter_repo = InMemoryMeterAssetRepo()
    so_repo = InMemoryServiceOrderRepo()
    wo_repo = InMemoryWorkOrderRepo()

    conn = ConnectionSpec.create(
        slug="sap-webhook",
        name="SAP Webhook",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.WEBHOOK,
        endpoint_url="http://localhost:9100/enterprise",
    ).unwrap()
    await conn_repo.save_connection(conn)

    so_entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="ServiceOrders",
        canonical_entity_type=CanonicalSyncEntityType.SERVICE_ORDER,
        sync_mode=SyncMode.WEBHOOK,
        webhook_secret_ref="wh_secret_key",
    ).unwrap()
    wo_entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="WorkOrders",
        canonical_entity_type=CanonicalSyncEntityType.WORK_ORDER,
        sync_mode=SyncMode.WEBHOOK,
        webhook_secret_ref="wh_secret_key",
    ).unwrap()
    await conn_repo.save_entity(so_entity)
    await conn_repo.save_entity(wo_entity)

    activities = MasterDataSyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=_StubDiscoveryConnector(EntityBatchPage("unused", ())),
        meter_asset_repo=meter_repo,
        service_order_repo=so_repo,
        work_order_repo=wo_repo,
        raw_event_repo=raw_repo,
    )

    so_ev_id = raw_repo.seed_webhook_records(
        (
            {
                "external_order_id": "CIS-WH-001",
                "service_point_id": "SP-WH-01",
                "order_type": "CONNECT",
                "status": "RECEIVED",
                "meter_serial": "LG-900201",
            },
        )
    )
    so_outcome = await activities.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=so_entity.id,
            trigger_type=SyncTriggerType.WEBHOOK.value,
            correlation_id="corr-wh-so-1",
            raw_event_audit_id=so_ev_id,
        )
    )
    assert so_outcome.status == SyncRunStatus.COMPLETED.value
    assert so_outcome.records_synced == 1
    assert await so_repo.get_by_external_id("CIS-WH-001") is not None

    wo_ev_id = raw_repo.seed_webhook_records(
        (
            {
                "external_work_order_id": "SAP-WO-WH-001",
                "service_point_id": "SP-WH-01",
                "work_type": "METER_INSPECTION",
                "status": "DISPATCHED",
                "priority": 2,
            },
        )
    )
    wo_outcome = await activities.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=wo_entity.id,
            trigger_type=SyncTriggerType.WEBHOOK.value,
            correlation_id="corr-wh-wo-1",
            raw_event_audit_id=wo_ev_id,
        )
    )
    assert wo_outcome.status == SyncRunStatus.COMPLETED.value
    assert wo_outcome.records_synced == 1
    assert await wo_repo.get_by_external_id("SAP-WO-WH-001") is not None


class _FailingDiscoveryConnector:
    def __init__(self, *, retryable: bool) -> None:
        self._retryable = retryable

    async def test_connection(
        self, endpoint_url: str, *, headers: Mapping[str, str] | None = None
    ) -> Result[str, DomainError]:
        _ = (endpoint_url, headers)
        return Result.fail(
            DomainError(
                code="PROBE_ERR",
                message="unreachable",
                remediation_hint="retry",
                retryable=self._retryable,
            )
        )

    async def discover_entities(
        self, endpoint_url: str, *, vendor: str, headers: Mapping[str, str] | None = None
    ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
        _ = (endpoint_url, vendor, headers)
        return Result.ok(())

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]:
        _ = (endpoint_url, entity_name, cursor, headers)
        return Result.fail(
            DomainError(
                code="REMOTE_FETCH_ERR",
                message="upstream failed",
                remediation_hint="check endpoint",
                retryable=self._retryable,
            )
        )


@pytest.mark.unit
async def test_master_data_sync_activity_handles_errors_and_invalid_records() -> None:
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    raw_repo = _InMemoryRawEventRepo()
    meter_repo = InMemoryMeterAssetRepo()
    so_repo = InMemoryServiceOrderRepo()
    wo_repo = InMemoryWorkOrderRepo()

    activities_non_retry = MasterDataSyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=_FailingDiscoveryConnector(retryable=False),
        meter_asset_repo=meter_repo,
        service_order_repo=so_repo,
        work_order_repo=wo_repo,
        raw_event_repo=raw_repo,
    )

    # Missing connection -> non-retryable error
    with pytest.raises(ApplicationError):
        await activities_non_retry.execute_master_data_sync(
            MasterDataSyncInput(
                connection_id="missing",
                connection_entity_id="missing",
                trigger_type="MANUAL",
                correlation_id="corr-missing",
            )
        )

    conn = ConnectionSpec.create(
        slug="sap-err-test",
        name="SAP Err",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/enterprise",
    ).unwrap()
    await conn_repo.save_connection(conn)

    # Missing entity -> non-retryable error
    with pytest.raises(ApplicationError):
        await activities_non_retry.execute_master_data_sync(
            MasterDataSyncInput(
                connection_id=conn.id,
                connection_entity_id="missing-ent",
                trigger_type="MANUAL",
                correlation_id="corr-missing-ent",
            )
        )

    meter_ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="MeterAssets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    await conn_repo.save_entity(meter_ent)

    # Non-retryable fetch error -> returns FAILED outcome cleanly
    failed_out = await activities_non_retry.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=meter_ent.id,
            trigger_type="SCHEDULED",
            correlation_id="corr-fetch-nonretry",
        )
    )
    assert failed_out.status == SyncRunStatus.FAILED.value
    assert "REMOTE_FETCH_ERR" in (failed_out.error_detail or "")

    # Retryable fetch error -> raises ApplicationError
    activities_retry = MasterDataSyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=_FailingDiscoveryConnector(retryable=True),
        meter_asset_repo=meter_repo,
        service_order_repo=so_repo,
        work_order_repo=wo_repo,
    )
    with pytest.raises(ApplicationError):
        await activities_retry.execute_master_data_sync(
            MasterDataSyncInput(
                connection_id=conn.id,
                connection_entity_id=meter_ent.id,
                trigger_type="MANUAL",
                correlation_id="corr-fetch-retry",
            )
        )

    # All invalid webhook records via Claim-Check -> FAILED run
    bad_rec_out = await activities_non_retry.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=meter_ent.id,
            trigger_type="WEBHOOK",
            correlation_id="corr-bad-rec",
            raw_event_audit_id=raw_repo.seed_webhook_records(({"missing_serial": "x"},)),
        )
    )
    assert bad_rec_out.status == SyncRunStatus.FAILED.value
    assert bad_rec_out.records_failed == 1

    # Invalid service order / work order + INTERVAL_READINGS passthrough
    so_ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="ServiceOrders",
        canonical_entity_type=CanonicalSyncEntityType.SERVICE_ORDER,
    ).unwrap()
    wo_ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="WorkOrders",
        canonical_entity_type=CanonicalSyncEntityType.WORK_ORDER,
    ).unwrap()
    ir_ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="IntervalReadings",
        canonical_entity_type=CanonicalSyncEntityType.INTERVAL_READINGS,
    ).unwrap()
    await conn_repo.save_entity(so_ent)
    await conn_repo.save_entity(wo_ent)
    await conn_repo.save_entity(ir_ent)

    bad_so = await activities_non_retry.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=so_ent.id,
            trigger_type="WEBHOOK",
            correlation_id="corr-bad-so",
            raw_event_audit_id=raw_repo.seed_webhook_records(({"external_order_id": ""},)),
        )
    )
    assert bad_so.status == SyncRunStatus.FAILED.value

    bad_wo = await activities_non_retry.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=wo_ent.id,
            trigger_type="WEBHOOK",
            correlation_id="corr-bad-wo",
            raw_event_audit_id=raw_repo.seed_webhook_records(({"external_work_order_id": ""},)),
        )
    )
    assert bad_wo.status == SyncRunStatus.FAILED.value

    ok_ir = await activities_non_retry.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=ir_ent.id,
            trigger_type="WEBHOOK",
            correlation_id="corr-ir",
            raw_event_audit_id=raw_repo.seed_webhook_records(
                ({"meter_serial": "LG-1", "value": 12.5},)
            ),
        )
    )
    assert ok_ir.status == SyncRunStatus.COMPLETED.value
    assert ok_ir.records_synced == 1


@pytest.mark.unit
async def test_master_data_sync_parses_vendor_aliases_decimals_and_existing_run() -> None:
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    raw_repo = _InMemoryRawEventRepo()
    meter_repo = InMemoryMeterAssetRepo()
    so_repo = InMemoryServiceOrderRepo()
    wo_repo = InMemoryWorkOrderRepo()

    conn = ConnectionSpec.create(
        slug="sap-alias-test",
        name="SAP Aliases",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/enterprise",
    ).unwrap()
    await conn_repo.save_connection(conn)

    meter_ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="MeterAssets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
    ).unwrap()
    so_ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="ServiceOrders",
        canonical_entity_type=CanonicalSyncEntityType.SERVICE_ORDER,
    ).unwrap()
    wo_ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="WorkOrders",
        canonical_entity_type=CanonicalSyncEntityType.WORK_ORDER,
    ).unwrap()
    await conn_repo.save_entity(meter_ent)
    await conn_repo.save_entity(so_ent)
    await conn_repo.save_entity(wo_ent)

    queued_run = SyncRun.queued(
        connection_entity_id=meter_ent.id,
        trigger_type=SyncTriggerType.MANUAL,
        correlation_id="corr-prequeued",
    )
    await run_repo.save_run(queued_run)

    activities = MasterDataSyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=_StubDiscoveryConnector(EntityBatchPage("unused", ())),
        meter_asset_repo=meter_repo,
        service_order_repo=so_repo,
        work_order_repo=wo_repo,
        raw_event_repo=raw_repo,
    )

    m_out = await activities.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=meter_ent.id,
            trigger_type="UNKNOWN_TRIGGER",
            correlation_id="corr-prequeued",
            sync_run_id=queued_run.id,
            raw_event_audit_id=raw_repo.seed_webhook_records(
                (
                    {
                        "meter_serial": "LG-DEC-1",
                        "ct_pt_multiplier": "2.5",
                        "hes_vendor": "landis_gyr",
                    },
                    {
                        "meter_serial": "LG-DEC-2",
                        "ct_pt_multiplier": "not-a-number",
                        "hes_vendor": "itron",
                    },
                )
            ),
        )
    )
    assert m_out.sync_run_id == queued_run.id
    assert m_out.records_synced == 2

    so_out = await activities.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=so_ent.id,
            trigger_type="WEBHOOK",
            correlation_id="corr-so-alias",
            raw_event_audit_id=raw_repo.seed_webhook_records(
                (
                    {
                        "external_order_id": "SO-A-1",
                        "service_point_id": "SP-A-1",
                        "order_type": "METER_EXCHANGE",
                        "status": "SCHEDULED",
                        "requested_at_utc": "2026-12-09T10:00:00Z",
                        "updated_at_utc": "2026-12-09T10:05:00",
                    },
                    {
                        "external_order_id": "SO-A-2",
                        "service_point_id": "SP-A-2",
                        "order_type": "UNKNOWN",
                        "status": "UNKNOWN",
                        "requested_at_utc": "bad-timestamp",
                    },
                )
            ),
        )
    )
    assert so_out.records_synced == 2

    wo_out = await activities.execute_master_data_sync(
        MasterDataSyncInput(
            connection_id=conn.id,
            connection_entity_id=wo_ent.id,
            trigger_type="WEBHOOK",
            correlation_id="corr-wo-alias",
            raw_event_audit_id=raw_repo.seed_webhook_records(
                (
                    {
                        "external_work_order_id": "WO-A-1",
                        "service_point_id": "SP-A-1",
                        "work_type": "INSPECT",
                        "status": "COMPLETED",
                        "priority": "1",
                        "created_at_utc": "2026-12-09T10:00:00Z",
                    },
                    {
                        "external_work_order_id": "WO-A-2",
                        "service_point_id": "SP-A-2",
                        "work_type": "REPAIR",
                        "status": "UNKNOWN_STAT",
                        "priority": 99,
                    },
                    {
                        "external_work_order_id": "WO-A-3",
                        "service_point_id": "SP-A-3",
                        "work_type": "REPAIR",
                        "status": "OPEN",
                        "priority": "99",
                    },
                )
            ),
        )
    )
    assert wo_out.records_synced == 3
