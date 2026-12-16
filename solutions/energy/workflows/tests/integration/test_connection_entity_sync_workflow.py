"""Unit & workflow tests for ConnectionEntitySyncActivities, per-entity ingestors, and workflow."""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import pytest
from temporalio.exceptions import ApplicationError

from audit import RawEventAudit
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    SyncMode,
    SyncRun,
    SyncRunStatus,
    SyncTriggerType,
)
from energy_canonical import (
    CanonicalSyncEntityType,
    ConnectionCategory,
)
from energy_connectors.discovery import (
    DiscoveredEntitySchema,
    EntityBatchPage,
)
from energy_workflows.activities import (
    ConnectionEntitySyncActivities,
    EntityRecordIngestorRegistry,
    MeterAssetRecordIngestor,
    build_default_entity_ingestor_registry,
)
from energy_workflows.activities.ingestors.base import parse_decimal
from energy_workflows.contracts import ConnectionEntitySyncInput
from http_client import (
    DistributedOAuth2TokenManager,
    HttpAuthExpiredError,
    OAuth2TokenRecord,
    OAuth2TokenStorePort,
)
from security import SsrfPolicy
from seedwork import (
    DomainError,
    JsonDict,
    NotFoundError,
    RateLimitedError,
    Result,
    TransientError,
    UpstreamFailureError,
)

from .._fakes import (
    InMemoryConsumerRepo,
    InMemoryGridTopologyRepo,
    InMemoryMeterAssetRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
    InMemoryPremiseRepo,
    InMemoryServiceOrderRepo,
    InMemoryServicePointRepo,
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
                NotFoundError(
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

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        return next(
            (
                e
                for e in self._events.values()
                if e.source_system == source_system and e.external_dedup_key == external_dedup_key
            ),
            None,
        )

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
                NotFoundError(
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

    async def list_runs_by_entity(
        self, connection_entity_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        matched = [r for r in self.runs.values() if r.connection_entity_id == connection_entity_id]
        return tuple(matched[offset : offset + limit])

    async def list_active_runs_by_entity(self, connection_entity_id: str) -> tuple[SyncRun, ...]:
        return tuple(
            r
            for r in self.runs.values()
            if r.connection_entity_id == connection_entity_id
            and r.status in {SyncRunStatus.QUEUED, SyncRunStatus.RUNNING}
        )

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
async def test_connection_entity_sync_syncs_meter_assets() -> None:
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
    activities = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=discovery,
        ingestor_registry=build_default_entity_ingestor_registry(
            consumer_repo=InMemoryConsumerRepo(),
            premise_repo=InMemoryPremiseRepo(),
            service_point_repo=InMemoryServicePointRepo(),
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            grid_topology_repo=InMemoryGridTopologyRepo(),
            meter_asset_repo=meter_repo,
            service_order_repo=so_repo,
            work_order_repo=wo_repo,
        ),
        secret_provider=_FakeSecretProvider({"sap_api_key": "key-xyz"}),
    )

    outcome = await activities.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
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
async def test_connection_entity_sync_ingests_claim_check_webhook_orders() -> None:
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
    ).unwrap()
    wo_entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="WorkOrders",
        canonical_entity_type=CanonicalSyncEntityType.WORK_ORDER,
        sync_mode=SyncMode.WEBHOOK,
    ).unwrap()
    await conn_repo.save_entity(so_entity)
    await conn_repo.save_entity(wo_entity)

    activities = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=_StubDiscoveryConnector(EntityBatchPage("unused", ())),
        ingestor_registry=build_default_entity_ingestor_registry(
            consumer_repo=InMemoryConsumerRepo(),
            premise_repo=InMemoryPremiseRepo(),
            service_point_repo=InMemoryServicePointRepo(),
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            grid_topology_repo=InMemoryGridTopologyRepo(),
            meter_asset_repo=meter_repo,
            service_order_repo=so_repo,
            work_order_repo=wo_repo,
        ),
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
    so_outcome = await activities.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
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
    wo_outcome = await activities.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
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
        if self._retryable:
            return Result.fail(
                TransientError(
                    code="PROBE_ERR",
                    message="unreachable",
                    remediation_hint="retry",
                )
            )
        return Result.fail(
            UpstreamFailureError(
                code="PROBE_ERR",
                message="unreachable",
                remediation_hint="retry",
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
        if self._retryable:
            return Result.fail(
                TransientError(
                    code="REMOTE_FETCH_ERR",
                    message="upstream failed",
                    remediation_hint="check endpoint",
                )
            )
        return Result.fail(
            UpstreamFailureError(
                code="REMOTE_FETCH_ERR",
                message="upstream failed",
                remediation_hint="check endpoint",
            )
        )


@pytest.mark.unit
async def test_connection_entity_sync_handles_invalid_records() -> None:
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    raw_repo = _InMemoryRawEventRepo()
    meter_repo = InMemoryMeterAssetRepo()
    so_repo = InMemoryServiceOrderRepo()
    wo_repo = InMemoryWorkOrderRepo()

    default_registry = build_default_entity_ingestor_registry(
        consumer_repo=InMemoryConsumerRepo(),
        premise_repo=InMemoryPremiseRepo(),
        service_point_repo=InMemoryServicePointRepo(),
        hes_binding_repo=InMemoryMeterHesBindingRepo(),
        grid_topology_repo=InMemoryGridTopologyRepo(),
        meter_asset_repo=meter_repo,
        service_order_repo=so_repo,
        work_order_repo=wo_repo,
    )
    activities_non_retry = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=_FailingDiscoveryConnector(retryable=False),
        ingestor_registry=default_registry,
        raw_event_repo=raw_repo,
    )

    # Missing connection -> non-retryable error
    with pytest.raises(ApplicationError):
        await activities_non_retry.execute_connection_entity_sync(
            ConnectionEntitySyncInput(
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
        await activities_non_retry.execute_connection_entity_sync(
            ConnectionEntitySyncInput(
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
    failed_out = await activities_non_retry.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
            connection_id=conn.id,
            connection_entity_id=meter_ent.id,
            trigger_type="SCHEDULED",
            correlation_id="corr-fetch-nonretry",
        )
    )
    assert failed_out.status == SyncRunStatus.FAILED.value
    assert "REMOTE_FETCH_ERR" in (failed_out.error_detail or "")

    # Retryable fetch error -> raises ApplicationError
    activities_retry = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=_FailingDiscoveryConnector(retryable=True),
        ingestor_registry=default_registry,
    )
    with pytest.raises(ApplicationError):
        await activities_retry.execute_connection_entity_sync(
            ConnectionEntitySyncInput(
                connection_id=conn.id,
                connection_entity_id=meter_ent.id,
                trigger_type="MANUAL",
                correlation_id="corr-fetch-retry",
            )
        )

    # All invalid webhook records via Claim-Check -> FAILED run
    bad_rec_out = await activities_non_retry.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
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

    bad_so = await activities_non_retry.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
            connection_id=conn.id,
            connection_entity_id=so_ent.id,
            trigger_type="WEBHOOK",
            correlation_id="corr-bad-so",
            raw_event_audit_id=raw_repo.seed_webhook_records(({"external_order_id": ""},)),
        )
    )
    assert bad_so.status == SyncRunStatus.FAILED.value

    bad_wo = await activities_non_retry.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
            connection_id=conn.id,
            connection_entity_id=wo_ent.id,
            trigger_type="WEBHOOK",
            correlation_id="corr-bad-wo",
            raw_event_audit_id=raw_repo.seed_webhook_records(({"external_work_order_id": ""},)),
        )
    )
    assert bad_wo.status == SyncRunStatus.FAILED.value

    ir_out = await activities_non_retry.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
            connection_id=conn.id,
            connection_entity_id=ir_ent.id,
            trigger_type="WEBHOOK",
            correlation_id="corr-ir",
            raw_event_audit_id=raw_repo.seed_webhook_records(
                ({"meter_serial": "LG-1", "value": 12.5},)
            ),
        )
    )
    assert ir_out.status == SyncRunStatus.FAILED.value
    assert ir_out.records_synced == 0
    assert ir_out.records_failed == 1
    assert "INTERVAL_STREAM_USE_BRONZE_PIPELINE" in (ir_out.error_detail or "")


@pytest.mark.unit
async def test_connection_entity_sync_parses_vendor_aliases() -> None:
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

    activities = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=_StubDiscoveryConnector(EntityBatchPage("unused", ())),
        ingestor_registry=build_default_entity_ingestor_registry(
            consumer_repo=InMemoryConsumerRepo(),
            premise_repo=InMemoryPremiseRepo(),
            service_point_repo=InMemoryServicePointRepo(),
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            grid_topology_repo=InMemoryGridTopologyRepo(),
            meter_asset_repo=meter_repo,
            service_order_repo=so_repo,
            work_order_repo=wo_repo,
        ),
        raw_event_repo=raw_repo,
    )

    m_out = await activities.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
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
    assert m_out.status == SyncRunStatus.PARTIAL.value
    assert m_out.records_synced == 1
    assert m_out.records_failed == 1
    assert m_out.error_detail is not None and "INVALID_DECIMAL_VALUE" in m_out.error_detail

    so_out = await activities.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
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
                        "updated_at_utc": "2026-12-09T10:05:00Z",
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
    assert so_out.records_synced == 1
    assert so_out.records_failed == 1

    wo_out = await activities.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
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
    assert wo_out.records_synced == 1
    assert wo_out.records_failed == 2


@pytest.mark.unit
async def test_connection_entity_sync_marks_queued_run_failed_when_ingestor_unregistered() -> None:
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    conn = ConnectionSpec.create(
        slug="empty-registry-test",
        name="Empty Registry Test",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.internal/api",
    ).unwrap()
    conn_repo.connections[conn.id] = conn
    ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="MeterAssets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    conn_repo.entities[ent.id] = ent
    queued_run = SyncRun.queued(
        connection_entity_id=ent.id,
        trigger_type=SyncTriggerType.MANUAL,
        correlation_id="corr-unregistered",
    )
    await run_repo.save_run(queued_run)

    stub_discovery = _StubDiscoveryConnector(
        EntityBatchPage(entity_name="MeterAssets", records=(), next_cursor=None, has_more=False)
    )
    activities = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=stub_discovery,
        ingestor_registry=EntityRecordIngestorRegistry(),
    )
    with pytest.raises(ApplicationError, match="UNSUPPORTED_SYNC_ENTITY_TYPE"):
        await activities.execute_connection_entity_sync(
            ConnectionEntitySyncInput(
                connection_id=conn.id,
                connection_entity_id=ent.id,
                trigger_type="MANUAL",
                correlation_id="corr-unregistered",
                sync_run_id=queued_run.id,
            )
        )
    persisted = await run_repo.get_run_by_id(queued_run.id)
    assert persisted is not None
    assert persisted.status is SyncRunStatus.FAILED
    assert "UNSUPPORTED_SYNC_ENTITY_TYPE" in (persisted.error_detail or "")


@pytest.mark.unit
async def test_connection_entity_sync_marks_queued_run_failed_when_connection_missing() -> None:
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    queued_run = SyncRun.queued(
        connection_entity_id="ig_ent_missing",
        trigger_type=SyncTriggerType.MANUAL,
        correlation_id="corr-missing-conn",
    )
    await run_repo.save_run(queued_run)

    stub_discovery = _StubDiscoveryConnector(
        EntityBatchPage(entity_name="MeterAssets", records=(), next_cursor=None, has_more=False)
    )
    activities = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=stub_discovery,
        ingestor_registry=EntityRecordIngestorRegistry(),
    )
    with pytest.raises(ApplicationError, match="CONNECTION_NOT_FOUND"):
        await activities.execute_connection_entity_sync(
            ConnectionEntitySyncInput(
                connection_id="ig_con_missing",
                connection_entity_id="ig_ent_missing",
                trigger_type="MANUAL",
                correlation_id="corr-missing-conn",
                sync_run_id=queued_run.id,
            )
        )
    persisted = await run_repo.get_run_by_id(queued_run.id)
    assert persisted is not None
    assert persisted.status is SyncRunStatus.FAILED
    assert "CONNECTION_NOT_FOUND" in (persisted.error_detail or "")


@pytest.mark.unit
def test_default_entity_ingestor_registry_covers_every_canonical_sync_entity_type() -> None:
    registry = build_default_entity_ingestor_registry(
        consumer_repo=InMemoryConsumerRepo(),
        premise_repo=InMemoryPremiseRepo(),
        service_point_repo=InMemoryServicePointRepo(),
        meter_asset_repo=InMemoryMeterAssetRepo(),
        hes_binding_repo=InMemoryMeterHesBindingRepo(),
        grid_topology_repo=InMemoryGridTopologyRepo(),
        service_order_repo=InMemoryServiceOrderRepo(),
        work_order_repo=InMemoryWorkOrderRepo(),
    )
    for entity_type in CanonicalSyncEntityType:
        ingestor = registry.resolve(entity_type)
        assert ingestor is not None, f"Missing ingestor for {entity_type.value}"
        assert ingestor.entity_type is entity_type


@pytest.mark.unit
async def test_connection_entity_sync_preserves_cursor_on_failed_page() -> None:
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    conn = ConnectionSpec.create(
        slug="cursor-preserve-test",
        name="Cursor Preserve Test",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.internal/api",
    ).unwrap()
    await conn_repo.save_connection(conn)
    ent = replace(
        ConnectionEntityConfig.create(
            connection_id=conn.id,
            source_entity_name="MeterAssets",
            canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
            sync_mode=SyncMode.MANUAL,
        ).unwrap(),
        checkpoint_cursor="cursor-before-failure",
    )
    await conn_repo.save_entity(ent)

    discovery = _StubDiscoveryConnector(
        EntityBatchPage(
            entity_name="MeterAssets",
            records=({"missing_meter_serial": "bad"},),
            next_cursor="cursor-should-not-advance",
            has_more=True,
        )
    )
    activities = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=discovery,
        ingestor_registry=build_default_entity_ingestor_registry(
            consumer_repo=InMemoryConsumerRepo(),
            premise_repo=InMemoryPremiseRepo(),
            service_point_repo=InMemoryServicePointRepo(),
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            grid_topology_repo=InMemoryGridTopologyRepo(),
            meter_asset_repo=InMemoryMeterAssetRepo(),
            service_order_repo=InMemoryServiceOrderRepo(),
            work_order_repo=InMemoryWorkOrderRepo(),
        ),
    )
    outcome = await activities.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
            connection_id=conn.id,
            connection_entity_id=ent.id,
            trigger_type=SyncTriggerType.MANUAL.value,
            correlation_id="corr-cursor-preserve",
        )
    )
    assert outcome.status == SyncRunStatus.FAILED.value
    assert outcome.next_cursor == "cursor-before-failure"
    updated_ent = await conn_repo.get_entity_by_id(ent.id)
    assert updated_ent is not None
    assert updated_ent.checkpoint_cursor == "cursor-before-failure"


@pytest.mark.unit
async def test_connection_entity_sync_raises_retryable_when_final_save_run_fails() -> None:
    class _FailOnSecondSaveRunRepo(_InMemorySyncRunRepo):
        def __init__(self) -> None:
            super().__init__()
            self._save_count = 0

        async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
            self._save_count += 1
            if self._save_count >= 2:
                return Result.fail(
                    TransientError(
                        code="SYNC_RUN_PERSIST_FAILED",
                        message="Transient DB error while finalizing SyncRun",
                        remediation_hint="Retry activity",
                    )
                )
            return await super().save_run(run)

    conn_repo = _InMemoryConnectionRepo()
    run_repo = _FailOnSecondSaveRunRepo()
    conn = ConnectionSpec.create(
        slug="finalize-fail-test",
        name="Finalize Fail Test",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.internal/api",
    ).unwrap()
    await conn_repo.save_connection(conn)
    ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="MeterAssets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    await conn_repo.save_entity(ent)

    discovery = _StubDiscoveryConnector(
        EntityBatchPage(
            entity_name="MeterAssets",
            records=({"meter_serial": "LG-FIN-1"},),
            next_cursor="cur-fin-1",
            has_more=False,
        )
    )
    activities = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=discovery,
        ingestor_registry=build_default_entity_ingestor_registry(
            consumer_repo=InMemoryConsumerRepo(),
            premise_repo=InMemoryPremiseRepo(),
            service_point_repo=InMemoryServicePointRepo(),
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            grid_topology_repo=InMemoryGridTopologyRepo(),
            meter_asset_repo=InMemoryMeterAssetRepo(),
            service_order_repo=InMemoryServiceOrderRepo(),
            work_order_repo=InMemoryWorkOrderRepo(),
        ),
    )
    with pytest.raises(ApplicationError, match="SYNC_RUN_PERSIST_FAILED") as exc_info:
        await activities.execute_connection_entity_sync(
            ConnectionEntitySyncInput(
                connection_id=conn.id,
                connection_entity_id=ent.id,
                trigger_type=SyncTriggerType.MANUAL.value,
                correlation_id="corr-finalize-err",
            )
        )
    assert exc_info.value.non_retryable is False


@pytest.mark.unit
def test_parse_decimal_rejects_non_finite_values() -> None:
    fallback = Decimal("1")
    for raw in (float("nan"), float("inf"), float("-inf"), "NaN", "Infinity", "-Infinity", "abc"):
        assert parse_decimal(raw, fallback) == fallback
    assert parse_decimal("2.5", fallback) == Decimal("2.5")
    assert parse_decimal(4, fallback) == Decimal("4")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_entity_sync_propagates_429_retry_after_to_temporal() -> None:
    class _RateLimitedDiscovery:
        async def test_connection(
            self,
            endpoint_url: str,
            *,
            headers: Mapping[str, str] | None = None,
        ) -> Result[str, DomainError]:
            _ = (endpoint_url, headers)
            return Result.ok("ok")

        async def discover_entities(
            self,
            endpoint_url: str,
            *,
            vendor: str,
            headers: Mapping[str, str] | None = None,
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
                RateLimitedError(
                    code="HTTP_429",
                    message="Rate limited by upstream ERP.",
                    remediation_hint="Back off.",
                    retry_after_seconds=45.0,
                )
            )

    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    conn = ConnectionSpec.create(
        slug="rate-limited-sap",
        name="Rate Limited SAP",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.internal/api",
    ).unwrap()
    await conn_repo.save_connection(conn)
    ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="MeterAssets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    await conn_repo.save_entity(ent)

    activities = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=_RateLimitedDiscovery(),
        ingestor_registry=build_default_entity_ingestor_registry(
            consumer_repo=InMemoryConsumerRepo(),
            premise_repo=InMemoryPremiseRepo(),
            service_point_repo=InMemoryServicePointRepo(),
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            grid_topology_repo=InMemoryGridTopologyRepo(),
            meter_asset_repo=InMemoryMeterAssetRepo(),
            service_order_repo=InMemoryServiceOrderRepo(),
            work_order_repo=InMemoryWorkOrderRepo(),
        ),
    )
    with pytest.raises(ApplicationError) as exc_info:
        await activities.execute_connection_entity_sync(
            ConnectionEntitySyncInput(
                connection_id=conn.id,
                connection_entity_id=ent.id,
                trigger_type=SyncTriggerType.MANUAL.value,
                correlation_id="corr-429",
            )
        )
    assert exc_info.value.non_retryable is False
    assert exc_info.value.type == "HTTP_429"
    assert exc_info.value.next_retry_delay == timedelta(seconds=45.0)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_entity_sync_replays_once_after_oauth2_401_rotation() -> None:
    class _MemTokenStore(OAuth2TokenStorePort):
        def __init__(self, initial: OAuth2TokenRecord) -> None:
            self._lock = asyncio.Lock()
            self._tok: OAuth2TokenRecord | None = initial

        async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
            _ = connection_id
            return self._tok

        async def refresh_under_lock(
            self,
            connection_id: str,
            refresher: Callable[
                [OAuth2TokenRecord | None],
                Awaitable[Result[OAuth2TokenRecord, DomainError]],
            ],
        ) -> Result[OAuth2TokenRecord, DomainError]:
            _ = connection_id
            async with self._lock:
                res = await refresher(self._tok)
                if res.is_ok:
                    self._tok = res.unwrap()
                return res

        async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
            _ = connection_id
            self._tok = None
            return Result.ok(True)

    class _RotateOn401Discovery:
        def __init__(self) -> None:
            self.seen_auth_headers: list[str | None] = []

        async def test_connection(
            self,
            endpoint_url: str,
            *,
            headers: Mapping[str, str] | None = None,
        ) -> Result[str, DomainError]:
            _ = (endpoint_url, headers)
            return Result.ok("ok")

        async def discover_entities(
            self,
            endpoint_url: str,
            *,
            vendor: str,
            headers: Mapping[str, str] | None = None,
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
            _ = (endpoint_url, entity_name, cursor)
            auth = (headers or {}).get("Authorization")
            self.seen_auth_headers.append(auth)
            if auth == "Bearer stale-tok":
                return Result.fail(
                    HttpAuthExpiredError(
                        code="HTTP_401",
                        message="Access token expired.",
                        remediation_hint="Refresh token.",
                        status_code=401,
                    )
                )
            return Result.ok(
                EntityBatchPage(
                    entity_name="MeterAssets",
                    records=({"meter_serial": "LG-OAUTH-1"},),
                    next_cursor="cur-oauth-1",
                    has_more=False,
                )
            )

    class _FakeSecretProvider:
        def __init__(self, secrets: dict[str, str]) -> None:
            self._secrets = secrets

        def get_secret(self, key: str) -> Result[str, DomainError]:
            if key in self._secrets:
                return Result.ok(self._secrets[key])
            return Result.fail(
                NotFoundError(
                    code="SECRET_NOT_FOUND",
                    message=f"Secret '{key}' not found.",
                    remediation_hint="Mount secret.",
                )
            )

    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    meter_repo = InMemoryMeterAssetRepo()
    conn = ConnectionSpec.create(
        slug="oauth2-sap",
        name="OAuth2 SAP",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/enterprise",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="sap_oauth2_creds",
    ).unwrap()
    await conn_repo.save_connection(conn)
    ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="MeterAssets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    await conn_repo.save_entity(ent)

    token_store = _MemTokenStore(
        OAuth2TokenRecord(
            connection_id=conn.id,
            access_token="stale-tok",
            expires_at_utc=now + timedelta(minutes=30),
            updated_at_utc=now,
        )
    )

    def _idp_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "fresh-rotated-tok", "expires_in": 3600})

    discovery = _RotateOn401Discovery()
    secret_payload = json.dumps(
        {
            "token_url": "http://127.0.0.1:9100/oauth/token",
            "client_id": "sap-client",
            "client_secret": "sap-secret",
        }
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_idp_handler)) as idp_client:
        oauth2_mgr = DistributedOAuth2TokenManager(
            token_store=token_store,
            http_client=idp_client,
            ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
            clock=lambda: now,
        )
        activities = ConnectionEntitySyncActivities(
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            discovery_connector=discovery,
            ingestor_registry=build_default_entity_ingestor_registry(
                consumer_repo=InMemoryConsumerRepo(),
                premise_repo=InMemoryPremiseRepo(),
                service_point_repo=InMemoryServicePointRepo(),
                hes_binding_repo=InMemoryMeterHesBindingRepo(),
                grid_topology_repo=InMemoryGridTopologyRepo(),
                meter_asset_repo=meter_repo,
                service_order_repo=InMemoryServiceOrderRepo(),
                work_order_repo=InMemoryWorkOrderRepo(),
            ),
            secret_provider=_FakeSecretProvider({"sap_oauth2_creds": secret_payload}),
            oauth2_token_manager=oauth2_mgr,
            clock=lambda: now,
        )
        outcome = await activities.execute_connection_entity_sync(
            ConnectionEntitySyncInput(
                connection_id=conn.id,
                connection_entity_id=ent.id,
                trigger_type=SyncTriggerType.MANUAL.value,
                correlation_id="corr-oauth-401",
            )
        )
        assert outcome.status == SyncRunStatus.COMPLETED.value
        assert outcome.records_synced == 1
        assert discovery.seen_auth_headers == ["Bearer stale-tok", "Bearer fresh-rotated-tok"]
        assert await meter_repo.get_current_by_serial("LG-OAUTH-1") is not None


@pytest.mark.unit
async def test_connection_entity_sync_claim_check_spill_for_cim_entities() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    raw_repo = _InMemoryRawEventRepo()
    storage = InMemoryObjectStorage()
    consumer_repo = InMemoryConsumerRepo()
    premise_repo = InMemoryPremiseRepo()
    sp_repo = InMemoryServicePointRepo()
    meter_repo = InMemoryMeterAssetRepo()
    binding_repo = InMemoryMeterHesBindingRepo()
    topo_repo = InMemoryGridTopologyRepo()

    conn = ConnectionSpec.create(
        slug="cim-erp-sync",
        name="CIM ERP",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/enterprise",
    ).unwrap()
    await conn_repo.save_connection(conn)

    consumer_entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    premise_entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    sp_entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="ServicePoints",
        canonical_entity_type=CanonicalSyncEntityType.SERVICE_POINT,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    binding_entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="MeterHesBindings",
        canonical_entity_type=CanonicalSyncEntityType.METER_HES_BINDING,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    topo_entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="GridTopology",
        canonical_entity_type=CanonicalSyncEntityType.GRID_TOPOLOGY,
        sync_mode=SyncMode.MANUAL,
    ).unwrap()
    for ent in (consumer_entity, premise_entity, sp_entity, binding_entity, topo_entity):
        await conn_repo.save_entity(ent)

    # Large Consumer page (> 100 KiB) triggers L1 claim-check spill to ObjectStoragePort
    large_bio = "x" * 110_000
    large_consumer_rec: JsonDict = {
        "account_number": "ACC-SPILL-1",
        "full_name": "Grace Hopper",
        "consumer_type": "COMMERCIAL",
        "email": "grace@utility.example",
        "notes_padding": large_bio,
    }
    page_by_entity: dict[str, EntityBatchPage] = {
        "Consumers": EntityBatchPage(entity_name="Consumers", records=(large_consumer_rec,)),
        "Premises": EntityBatchPage(
            entity_name="Premises",
            records=(
                {
                    "premise_code": "PRM-SPILL-1",
                    "street_address": "1 Hopper Blvd",
                    "city": "Arlington",
                    "postal_code": "22201",
                    "premise_type": "COMMERCIAL",
                },
            ),
        ),
        "ServicePoints": EntityBatchPage(
            entity_name="ServicePoints",
            records=(
                {
                    "service_point_code": "SP-SPILL-1",
                    "premise_code": "PRM-SPILL-1",
                    "account_number": "ACC-SPILL-1",
                    "service_class": "COM-A",
                },
            ),
        ),
        "MeterHesBindings": EntityBatchPage(
            entity_name="MeterHesBindings",
            records=(
                {
                    "meter_serial": "MTR-SPILL-1",
                    "hes_vendor": "landis_gyr",
                    "hes_endpoint_key": "lg-main",
                    "hes_device_id": "DEV-SPILL-1",
                },
            ),
        ),
        "GridTopology": EntityBatchPage(
            entity_name="GridTopology",
            records=(
                {
                    "service_point_code": "SP-SPILL-1",
                    "substation_id": "SUB-01",
                    "feeder_id": "FDR-01",
                    "transformer_id": "TX-01",
                    "phase_configuration": "ABC",
                },
            ),
        ),
    }

    class _RoutedDiscovery:
        async def test_connection(
            self, endpoint_url: str, *, headers: Mapping[str, str] | None = None
        ) -> Result[str, DomainError]:
            _ = (endpoint_url, headers)
            return Result.ok("ok")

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
            _ = (endpoint_url, cursor, headers)
            return Result.ok(page_by_entity[entity_name])

    activities = ConnectionEntitySyncActivities(
        connection_repo=conn_repo,
        sync_run_repo=run_repo,
        discovery_connector=_RoutedDiscovery(),
        ingestor_registry=build_default_entity_ingestor_registry(
            consumer_repo=consumer_repo,
            premise_repo=premise_repo,
            service_point_repo=sp_repo,
            meter_asset_repo=meter_repo,
            hes_binding_repo=binding_repo,
            grid_topology_repo=topo_repo,
            service_order_repo=InMemoryServiceOrderRepo(),
            work_order_repo=InMemoryWorkOrderRepo(),
        ),
        raw_event_repo=raw_repo,
        object_storage=storage,
        clock=lambda: now,
    )

    for ent in (consumer_entity, premise_entity, sp_entity, binding_entity, topo_entity):
        outcome = await activities.execute_connection_entity_sync(
            ConnectionEntitySyncInput(
                connection_id=conn.id,
                connection_entity_id=ent.id,
                trigger_type=SyncTriggerType.MANUAL.value,
                correlation_id=f"corr-{ent.source_entity_name}",
            )
        )
        assert outcome.status == SyncRunStatus.COMPLETED.value
        assert outcome.records_synced == 1

    # Verify L1 Claim-Check spill occurred for Consumers (>100 KiB)
    assert len(storage.blobs) == 1
    spilled_uri = next(iter(storage.blobs.keys()))
    assert spilled_uri.startswith("claim-check/")
    assert raw_repo._events  # L1 RawEventAudit written for all 5 entities
    consumer = await consumer_repo.get_by_account_number("ACC-SPILL-1")
    assert consumer is not None and consumer.source_event_id is not None
    assert await premise_repo.get_by_code("PRM-SPILL-1") is not None
    assert await sp_repo.get_by_code("SP-SPILL-1") is not None
    assert await binding_repo.get_by_serial("MTR-SPILL-1") is not None
    topo = await topo_repo.get_by_service_point_code("SP-SPILL-1")
    assert topo is not None and topo.feeder_id == "FDR-01"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_meter_asset_ingestor_rejects_zero_multiplier_and_invalid_status() -> None:
    ingestor = MeterAssetRecordIngestor(InMemoryMeterAssetRepo())
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    zero_res = await ingestor.ingest_record(
        record={"meter_serial": "MTR-ZERO-1", "multiplier": 0},
        correlation_id="corr-zero",
        now_utc=now,
    )
    assert zero_res.is_err
    assert zero_res.unwrap_err().code == "INVALID_METER_MULTIPLIER"

    bad_status_res = await ingestor.ingest_record(
        record={"meter_serial": "MTR-BAD-1", "lifecycle_status": "BOGUS_STATE"},
        correlation_id="corr-bad-status",
        now_utc=now,
    )
    assert bad_status_res.is_err
    assert bad_status_res.unwrap_err().code == "INVALID_ENUM_VALUE"
