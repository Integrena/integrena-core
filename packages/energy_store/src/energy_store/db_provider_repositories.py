"""Concurrency-safe DatabaseProvider repository adapters for worker pools and stream handlers.

Every method opens an isolated SQLAlchemy AsyncSession from ``DatabaseProvider`` so
concurrent Temporal activities and Pub/Sub stream handlers never share a session.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import date, datetime

from sqlalchemy.ext.asyncio import AsyncSession

from canonical import (
    BatchManifest,
    BatchManifestRepositoryPort,
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
    Consumer,
    ConsumerRepositoryPort,
    DeliveryClaimResult,
    DeliveryLedgerEntry,
    DeliveryLedgerRepositoryPort,
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    DisconnectPolicy,
    DisconnectPolicyRepositoryPort,
    ExtractionJob,
    ExtractionJobRepositoryPort,
    ExtractionSlice,
    ExtractionSliceStatus,
    GemEntityType,
    GlobalEntityMapEntry,
    GlobalEntityMapRepositoryPort,
    GridTopology,
    GridTopologyRepositoryPort,
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterAssetVeeSnapshot,
    MeterHesBinding,
    MeterHesBindingRepositoryPort,
    MeterTopologySnapshot,
    OAuth2TokenRecord,
    OAuth2TokenStorePort,
    OutageRecord,
    OutageRepositoryPort,
    Premise,
    PremiseRepositoryPort,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    ServiceOrder,
    ServiceOrderRepositoryPort,
    ServicePoint,
    ServicePointRepositoryPort,
    SyncRun,
    SyncRunRepositoryPort,
    UtilityCalendarEvent,
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
    WebhookEventRoute,
    WorkOrder,
    WorkOrderRepositoryPort,
)
from database import DatabaseProvider
from energy_store.repositories import (
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyConnectionRepository,
    SqlAlchemyConsumerRepository,
    SqlAlchemyDeliveryLedgerRepository,
    SqlAlchemyDeviceCommandRepository,
    SqlAlchemyDisconnectPolicyRepository,
    SqlAlchemyExtractionJobRepository,
    SqlAlchemyGlobalEntityMapRepository,
    SqlAlchemyGridTopologyRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyMeterHesBindingRepository,
    SqlAlchemyOAuth2TokenRepository,
    SqlAlchemyOutageRepository,
    SqlAlchemyPremiseRepository,
    SqlAlchemyRawEventAuditRepository,
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyServicePointRepository,
    SqlAlchemySyncRunRepository,
    SqlAlchemyWebhookEndpointRepository,
    SqlAlchemyWorkOrderRepository,
)
from security import TokenCipherPort
from seedwork import DomainError, Result


async def run_db_read[T](
    db_provider: DatabaseProvider,
    fn: Callable[[AsyncSession], Awaitable[T]],
) -> T:
    """Execute a read operation inside an isolated DatabaseProvider session."""
    async with db_provider.session() as session:
        return await fn(session)


async def run_db_write_result[T](
    db_provider: DatabaseProvider,
    fn: Callable[[AsyncSession], Awaitable[Result[T, DomainError]]],
) -> Result[T, DomainError]:
    """Execute a write returning ``Result`` and commit/rollback in an isolated session."""
    async with db_provider.session() as session:
        try:
            res = await fn(session)
            if res.is_err:
                await session.rollback()
                return res
            await session.commit()
            return res
        except BaseException:
            await session.rollback()
            raise


class DatabaseProviderMeterAssetRepository(MeterAssetRepositoryPort):
    """Session-per-operation MeterAssetRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterAssetRepository(s).get_current_by_serial(meter_serial),
        )

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterAssetRepository(s).get_current_by_serials(meter_serials),
        )

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterAssetRepository(s).get_effective_at(meter_serial, at_utc),
        )

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyMeterAssetRepository(s).upsert_scd2(asset)
        )

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterAssetRepository(s).list_vee_snapshots_by_serials(
                meter_serials
            ),
        )

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterTopologySnapshot]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterAssetRepository(s).get_current_topology_by_serials(
                meter_serials
            ),
        )


class DatabaseProviderOutageRepository(OutageRepositoryPort):
    """Session-per-operation OutageRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_external_id(self, external_outage_id: str) -> OutageRecord | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyOutageRepository(s).get_by_external_id(external_outage_id),
        )

    async def bulk_upsert(
        self, records: Sequence[OutageRecord]
    ) -> Result[tuple[OutageRecord, ...], DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyOutageRepository(s).bulk_upsert(records)
        )

    async def claim_overdue_open_outages(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        limit: int = 500,
    ) -> Result[tuple[OutageRecord, ...], DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyOutageRepository(s).claim_overdue_open_outages(
                older_than_utc=older_than_utc,
                escalation_workflow_id=escalation_workflow_id,
                now_utc=now_utc,
                lease_expires_at_utc=lease_expires_at_utc,
                limit=limit,
            ),
        )

    async def confirm_escalated(
        self,
        *,
        outage_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyOutageRepository(s).confirm_escalated(
                outage_ids=outage_ids,
                escalation_workflow_id=escalation_workflow_id,
                escalated_at_utc=escalated_at_utc,
            ),
        )

    async def release_escalation_claim(
        self,
        *,
        outage_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyOutageRepository(s).release_escalation_claim(
                outage_ids=outage_ids,
                escalation_workflow_id=escalation_workflow_id,
            ),
        )

    async def mark_restored(
        self,
        *,
        external_outage_id: str,
        restored_at_utc: datetime,
    ) -> Result[OutageRecord, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyOutageRepository(s).mark_restored(
                external_outage_id=external_outage_id,
                restored_at_utc=restored_at_utc,
            ),
        )


class DatabaseProviderExtractionJobRepository(ExtractionJobRepositoryPort):
    """Session-per-operation ExtractionJobRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def save_job(self, job: ExtractionJob) -> Result[ExtractionJob, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyExtractionJobRepository(s).save_job(job)
        )

    async def get_job_by_id(self, job_id: str) -> ExtractionJob | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyExtractionJobRepository(s).get_job_by_id(job_id)
        )

    async def get_job_by_correlation_id(self, correlation_id: str) -> ExtractionJob | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyExtractionJobRepository(s).get_job_by_correlation_id(
                correlation_id
            ),
        )

    async def list_slices_by_job_id(self, job_id: str) -> Sequence[ExtractionSlice]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyExtractionJobRepository(s).list_slices_by_job_id(job_id)
        )

    async def get_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyExtractionJobRepository(s).get_slice_by_id(slice_id)
        )

    async def save_slices(
        self, slices: Sequence[ExtractionSlice]
    ) -> Result[tuple[ExtractionSlice, ...], DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyExtractionJobRepository(s).save_slices(slices)
        )

    async def update_slice_status(
        self,
        *,
        slice_id: str,
        status: ExtractionSliceStatus,
        batch_manifest_id: str | None = None,
        error_code: str | None = None,
        error_detail: str | None = None,
        updated_at_utc: datetime | None = None,
    ) -> Result[ExtractionSlice, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyExtractionJobRepository(s).update_slice_status(
                slice_id=slice_id,
                status=status,
                batch_manifest_id=batch_manifest_id,
                error_code=error_code,
                error_detail=error_detail,
                updated_at_utc=updated_at_utc,
            ),
        )

    async def find_open_slices_for_window(
        self,
        *,
        hes_vendor: str,
        hes_endpoint_key: str,
        window_start_utc: datetime,
        window_end_utc: datetime,
        limit: int = 500,
    ) -> Sequence[ExtractionSlice]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyExtractionJobRepository(s).find_open_slices_for_window(
                hes_vendor=hes_vendor,
                hes_endpoint_key=hes_endpoint_key,
                window_start_utc=window_start_utc,
                window_end_utc=window_end_utc,
                limit=limit,
            ),
        )


class DatabaseProviderGlobalEntityMapRepository(GlobalEntityMapRepositoryPort):
    """Session-per-operation GlobalEntityMapRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def resolve_canonical_id(
        self,
        *,
        entity_type: GemEntityType,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).resolve_canonical_id(
                entity_type=entity_type,
                external_system=external_system,
                external_id=external_id,
            ),
        )

    async def resolve_external_id(
        self,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
        external_system: str,
    ) -> GlobalEntityMapEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).resolve_external_id(
                entity_type=entity_type,
                canonical_id=canonical_id,
                external_system=external_system,
            ),
        )

    async def list_for_canonical(
        self,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).list_for_canonical(
                entity_type=entity_type,
                canonical_id=canonical_id,
            ),
        )

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyGlobalEntityMapRepository(s).upsert(entry)
        )

    async def reassign_external_id(
        self,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
        external_system: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).reassign_external_id(
                entity_type=entity_type,
                canonical_id=canonical_id,
                external_system=external_system,
                new_external_id=new_external_id,
                updated_at_utc=updated_at_utc,
            ),
        )


class DatabaseProviderDeliveryLedgerRepository(DeliveryLedgerRepositoryPort):
    """Session-per-operation DeliveryLedgerRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).get_by_id(delivery_id),
        )

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).get_by_idempotency_key(idempotency_key),
        )

    async def list_by_source_ref(
        self,
        *,
        source_ref_type: DeliverySourceRefType,
        source_ref_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).list_by_source_ref(
                source_ref_type=source_ref_type,
                source_ref_id=source_ref_id,
                limit=limit,
            ),
        )

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyDeliveryLedgerRepository(s).claim_in_flight(entry, now_utc=now_utc),
        )

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDeliveryLedgerRepository(s).update_final(entry)
        )


class DatabaseProviderServiceOrderRepository(ServiceOrderRepositoryPort):
    """Session-per-operation ServiceOrderRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_id(self, order_id: str) -> ServiceOrder | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyServiceOrderRepository(s).get_by_id(order_id)
        )

    async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyServiceOrderRepository(s).get_by_external_id(external_order_id),
        )

    async def upsert(self, order: ServiceOrder) -> Result[ServiceOrder, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyServiceOrderRepository(s).upsert(order)
        )


class DatabaseProviderWorkOrderRepository(WorkOrderRepositoryPort):
    """Session-per-operation WorkOrderRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_id(self, work_order_id: str) -> WorkOrder | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyWorkOrderRepository(s).get_by_id(work_order_id)
        )

    async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyWorkOrderRepository(s).get_by_external_id(external_work_order_id),
        )

    async def upsert(self, order: WorkOrder) -> Result[WorkOrder, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyWorkOrderRepository(s).upsert(order)
        )


class DatabaseProviderBatchManifestRepository(BatchManifestRepositoryPort):
    """Session-per-operation BatchManifestRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_id(self, batch_id: str) -> BatchManifest | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyBatchManifestRepository(s).get_by_id(batch_id)
        )

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyBatchManifestRepository(s).get_by_bronze_sha256(bronze_sha256),
        )

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyBatchManifestRepository(s).save(manifest)
        )


class DatabaseProviderConnectionRepository(ConnectionRepositoryPort):
    """Session-per-operation ConnectionRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).list_connections()
        )

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).get_by_id(connection_id)
        )

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).get_by_slug(slug)
        )

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).save_connection(spec)
        )

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).delete_connection(connection_id)
        )

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).list_entities(connection_id)
        )

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).list_all_entities()
        )

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).get_entity_by_id(entity_id)
        )

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).save_entity(entity)
        )

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyConnectionRepository(s).record_entity_sync_progress(
                entity_id=entity_id,
                checkpoint_cursor=checkpoint_cursor,
                records_synced_delta=records_synced_delta,
                synced_at_utc=synced_at_utc,
            ),
        )

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).delete_entity(entity_id)
        )


class DatabaseProviderRawEventRepository(RawEventAuditRepositoryPort):
    """Session-per-operation RawEventAuditRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_id(event_id)
        )

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_sha256(payload_sha256),
        )

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_dedup_key(
                source_system=source_system,
                event_type=event_type,
                external_dedup_key=external_dedup_key,
            ),
        )

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_source_and_dedup_key(
                source_system=source_system,
                external_dedup_key=external_dedup_key,
            ),
        )

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyRawEventAuditRepository(s).save(event)
        )


class DatabaseProviderSyncRunRepository(SyncRunRepositoryPort):
    """Session-per-operation SyncRunRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemySyncRunRepository(s).get_run_by_id(run_id)
        )

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemySyncRunRepository(s).save_run(run)
        )

    async def list_runs_by_connection(
        self,
        connection_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).list_runs_by_connection(
                connection_id, limit=limit, offset=offset
            ),
        )

    async def list_runs_by_entity(
        self,
        connection_entity_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).list_runs_by_entity(
                connection_entity_id, limit=limit, offset=offset
            ),
        )

    async def list_active_runs_by_entity(
        self,
        connection_entity_id: str,
    ) -> tuple[SyncRun, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).list_active_runs_by_entity(
                connection_entity_id
            ),
        )

    async def count_runs_by_connection(self, connection_id: str) -> int:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).count_runs_by_connection(connection_id),
        )


class DatabaseProviderOAuth2TokenRepository(OAuth2TokenStorePort):
    """Session-per-operation OAuth2TokenStorePort backed by PostgreSQL ``SELECT ... FOR UPDATE``."""

    def __init__(self, db_provider: DatabaseProvider, *, cipher: TokenCipherPort) -> None:
        self._db = db_provider
        self._cipher = cipher

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyOAuth2TokenRepository(s, cipher=self._cipher).get_token(
                connection_id
            ),
        )

    async def refresh_under_lock(
        self,
        connection_id: str,
        refresher: Callable[
            [OAuth2TokenRecord | None],
            Awaitable[Result[OAuth2TokenRecord, DomainError]],
        ],
    ) -> Result[OAuth2TokenRecord, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyOAuth2TokenRepository(s, cipher=self._cipher).refresh_under_lock(
                connection_id, refresher
            ),
        )

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyOAuth2TokenRepository(s, cipher=self._cipher).delete_token(
                connection_id
            ),
        )


class DatabaseProviderConsumerRepository(ConsumerRepositoryPort):
    """Session-per-operation ConsumerRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConsumerRepository(s).get_by_id(consumer_id)
        )

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyConsumerRepository(s).get_by_account_number(account_number),
        )

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyConsumerRepository(s).upsert(consumer)
        )


class DatabaseProviderPremiseRepository(PremiseRepositoryPort):
    """Session-per-operation PremiseRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_id(self, premise_id: str) -> Premise | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyPremiseRepository(s).get_by_id(premise_id)
        )

    async def get_by_code(self, premise_code: str) -> Premise | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyPremiseRepository(s).get_by_code(premise_code)
        )

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyPremiseRepository(s).upsert(premise)
        )


class DatabaseProviderServicePointRepository(ServicePointRepositoryPort):
    """Session-per-operation ServicePointRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyServicePointRepository(s).get_by_id(service_point_id)
        )

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyServicePointRepository(s).get_by_code(service_point_code)
        )

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyServicePointRepository(s).upsert(service_point)
        )


class DatabaseProviderMeterHesBindingRepository(MeterHesBindingRepositoryPort):
    """Session-per-operation MeterHesBindingRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterHesBindingRepository(s).get_by_serial(meter_serial),
        )

    async def get_by_serials(self, meter_serials: Sequence[str]) -> Mapping[str, MeterHesBinding]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterHesBindingRepository(s).get_by_serials(meter_serials),
        )

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterHesBindingRepository(s).list_by_hes(
                hes_vendor, hes_endpoint_key, limit=limit, after_id=after_id
            ),
        )

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyMeterHesBindingRepository(s).upsert(binding)
        )


class DatabaseProviderGridTopologyRepository(GridTopologyRepositoryPort):
    """Session-per-operation GridTopologyRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGridTopologyRepository(s).get_by_service_point_code(
                service_point_code
            ),
        )

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyGridTopologyRepository(s).upsert(topology)
        )


class DatabaseProviderWebhookEndpointRepository(WebhookEndpointRepositoryPort):
    """Session-per-operation WebhookEndpointRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def list_endpoints(
        self, *, bound_connection_id: str | None = None
    ) -> tuple[WebhookEndpoint, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyWebhookEndpointRepository(s).list_endpoints(
                bound_connection_id=bound_connection_id
            ),
        )

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyWebhookEndpointRepository(s).get_by_id(endpoint_id)
        )

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyWebhookEndpointRepository(s).get_by_slug(endpoint_slug)
        )

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyWebhookEndpointRepository(s).save_endpoint(endpoint)
        )

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyWebhookEndpointRepository(s).delete_endpoint(endpoint_id)
        )

    async def save_route(self, route: WebhookEventRoute) -> Result[WebhookEventRoute, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyWebhookEndpointRepository(s).save_route(route)
        )

    async def delete_route(self, *, endpoint_id: str, route_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWebhookEndpointRepository(s).delete_route(
                endpoint_id=endpoint_id,
                route_id=route_id,
            ),
        )


class DatabaseProviderDisconnectPolicyRepository(DisconnectPolicyRepositoryPort):
    """Session-per-operation DisconnectPolicyRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDisconnectPolicyRepository(s).get_policy(policy_key)
        )

    async def save_policy(self, policy: DisconnectPolicy) -> Result[DisconnectPolicy, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDisconnectPolicyRepository(s).save_policy(policy)
        )

    async def list_calendar_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
    ) -> tuple[UtilityCalendarEvent, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDisconnectPolicyRepository(s).list_calendar_events(
                start_date=start_date, end_date=end_date, active_only=active_only
            ),
        )

    async def save_calendar_event(
        self, event: UtilityCalendarEvent
    ) -> Result[UtilityCalendarEvent, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDisconnectPolicyRepository(s).save_calendar_event(event)
        )

    async def delete_calendar_event(self, event_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyDisconnectPolicyRepository(s).delete_calendar_event(event_id),
        )


class DatabaseProviderDeviceCommandRepository(DeviceCommandRepositoryPort):
    """Session-per-operation DeviceCommandRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).get_batch_by_id(batch_id)
        )

    async def get_batches_by_ids(self, batch_ids: Sequence[str]) -> tuple[DeviceCommandBatch, ...]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).get_batches_by_ids(batch_ids)
        )

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_batch_by_external_id(
                source_system=source_system, external_batch_id=external_batch_id
            ),
        )

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_batch_by_workflow_id(
                temporal_workflow_id
            ),
        )

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).save_batch(batch)
        )

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).save_commands(commands)
        )

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).get_command_by_id(command_id)
        )

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_command_by_hes_command_id(
                hes_vendor=hes_vendor, hes_command_id=hes_command_id
            ),
        )

    async def list_commands_by_batch(
        self, batch_id: str, *, limit: int = 5000, offset: int = 0
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_commands_by_batch(
                batch_id, limit=limit, offset=offset
            ),
        )

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_active_commands_by_account(
                account_number
            ),
        )


__all__ = [
    "DatabaseProviderBatchManifestRepository",
    "DatabaseProviderConnectionRepository",
    "DatabaseProviderConsumerRepository",
    "DatabaseProviderDeliveryLedgerRepository",
    "DatabaseProviderDeviceCommandRepository",
    "DatabaseProviderDisconnectPolicyRepository",
    "DatabaseProviderExtractionJobRepository",
    "DatabaseProviderGlobalEntityMapRepository",
    "DatabaseProviderGridTopologyRepository",
    "DatabaseProviderMeterAssetRepository",
    "DatabaseProviderMeterHesBindingRepository",
    "DatabaseProviderOAuth2TokenRepository",
    "DatabaseProviderOutageRepository",
    "DatabaseProviderPremiseRepository",
    "DatabaseProviderRawEventRepository",
    "DatabaseProviderServiceOrderRepository",
    "DatabaseProviderServicePointRepository",
    "DatabaseProviderSyncRunRepository",
    "DatabaseProviderWebhookEndpointRepository",
    "DatabaseProviderWorkOrderRepository",
    "run_db_read",
    "run_db_write_result",
]
