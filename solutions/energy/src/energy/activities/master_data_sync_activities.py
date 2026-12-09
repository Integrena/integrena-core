"""Master Data Sync Temporal activities pulling/ingesting utility records into canonical tables."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

import structlog
from temporalio import activity

from canonical import (
    CanonicalSyncEntityType,
    ConnectionRepositoryPort,
    DomainError,
    JsonDict,
    MeterAsset,
    MeterAssetRepositoryPort,
    RawEventAuditRepositoryPort,
    Result,
    ServiceOrder,
    ServiceOrderRepositoryPort,
    ServiceOrderStatus,
    ServiceOrderType,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
    SyncTriggerType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderRepositoryPort,
    WorkOrderStatus,
)
from connectors.discovery import EntityDiscoveryPort, resolve_connection_auth_headers
from energy.contracts import MasterDataSyncInput, MasterDataSyncOutcomeDto
from secret_store import SecretProviderPort
from temporal.errors import raise_temporal_non_retryable_error, raise_temporal_retryable_error

logger = structlog.get_logger(__name__)

MAX_SYNC_PAGES_PER_RUN = 20


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _str_or_none(raw: object) -> str | None:
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return None


def _str_or_default(raw: object, default: str) -> str:
    val = _str_or_none(raw)
    return val if val is not None else default


def _parse_decimal(raw: object, default: Decimal) -> Decimal:
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        return Decimal(str(raw))
    if isinstance(raw, str) and raw.strip():
        try:
            return Decimal(raw.strip())
        except InvalidOperation:
            return default
    return default


def _parse_datetime(raw: object, fallback: datetime) -> datetime:
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
            return (
                parsed.astimezone(UTC) if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
            )
        except ValueError:
            return fallback
    return fallback


def _parse_trigger_type(raw: str) -> SyncTriggerType:
    norm = raw.strip().upper()
    for member in SyncTriggerType:
        if member.value == norm:
            return member
    return SyncTriggerType.MANUAL


def _parse_service_order_type(raw: object) -> ServiceOrderType:
    if isinstance(raw, str):
        norm = raw.strip().upper()
        alias_map: dict[str, ServiceOrderType] = {
            "CONNECT": ServiceOrderType.REMOTE_CONNECT,
            "DISCONNECT": ServiceOrderType.REMOTE_DISCONNECT,
            "METER_EXCHANGE": ServiceOrderType.METER_SWAP,
        }
        if norm in alias_map:
            return alias_map[norm]
        for member in ServiceOrderType:
            if member.value == norm:
                return member
    return ServiceOrderType.REMOTE_CONNECT


def _parse_service_order_status(raw: object) -> ServiceOrderStatus:
    if isinstance(raw, str):
        norm = raw.strip().upper()
        if norm == "SCHEDULED":
            return ServiceOrderStatus.VALIDATED
        for member in ServiceOrderStatus:
            if member.value == norm:
                return member
    return ServiceOrderStatus.RECEIVED


def _parse_work_order_status(raw: object) -> WorkOrderStatus:
    if isinstance(raw, str):
        norm = raw.strip().upper()
        if norm == "DISPATCHED":
            return WorkOrderStatus.ASSIGNED
        for member in WorkOrderStatus:
            if member.value == norm:
                return member
    return WorkOrderStatus.OPEN


def _parse_work_order_priority(raw: object) -> WorkOrderPriority:
    if isinstance(raw, int) and not isinstance(raw, bool):
        try:
            return WorkOrderPriority(raw)
        except ValueError:
            return WorkOrderPriority.NORMAL
    if isinstance(raw, str) and raw.strip().isdigit():
        try:
            return WorkOrderPriority(int(raw.strip()))
        except ValueError:
            return WorkOrderPriority.NORMAL
    return WorkOrderPriority.NORMAL


class MasterDataSyncActivities:
    """Dependency-injected Temporal activity handler for ``energy.MasterDataSyncWorkflow``."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        sync_run_repo: SyncRunRepositoryPort,
        discovery_connector: EntityDiscoveryPort,
        meter_asset_repo: MeterAssetRepositoryPort,
        service_order_repo: ServiceOrderRepositoryPort,
        work_order_repo: WorkOrderRepositoryPort,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        secret_provider: SecretProviderPort | None = None,
        max_pages_per_run: int = MAX_SYNC_PAGES_PER_RUN,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._connections = connection_repo
        self._sync_runs = sync_run_repo
        self._discovery = discovery_connector
        self._meter_assets = meter_asset_repo
        self._service_orders = service_order_repo
        self._work_orders = work_order_repo
        self._raw_events = raw_event_repo
        self._secrets = secret_provider
        self._max_pages_per_run = max(1, max_pages_per_run)
        self._clock = clock

    async def _sync_single_record(
        self,
        *,
        entity_type: CanonicalSyncEntityType,
        record: JsonDict,
        correlation_id: str,
        now: datetime,
    ) -> Result[None, DomainError]:
        if entity_type is CanonicalSyncEntityType.METER_ASSET:
            serial = _str_or_none(record.get("meter_serial"))
            if serial is None:
                return Result.fail(
                    DomainError(
                        code="MISSING_METER_SERIAL",
                        message="MeterAsset sync record is missing 'meter_serial'.",
                        remediation_hint="Include meter_serial in synced meter asset payloads.",
                        retryable=False,
                    )
                )
            hes_vendor = _str_or_default(record.get("hes_vendor"), "landis_gyr").lower()
            hes_endpoint_key = _str_or_default(
                record.get("hes_endpoint_key"), f"{hes_vendor}-default"
            )
            hes_device_id = _str_or_default(record.get("hes_device_id"), serial)
            tz_name = _str_or_default(
                record.get("meter_timezone") or record.get("iana_timezone"),
                "America/Chicago",
            )
            multiplier = _parse_decimal(
                record.get("ct_pt_multiplier") or record.get("multiplier"),
                Decimal("1"),
            )
            asset_res = MeterAsset.create(
                meter_serial=serial,
                hes_vendor=hes_vendor,
                hes_endpoint_key=hes_endpoint_key,
                hes_device_id=hes_device_id,
                iana_timezone=tz_name,
                effective_from_utc=now,
                service_point_id=_str_or_none(record.get("service_point_id")),
                premise_id=_str_or_none(record.get("premise_id")),
                sap_equipment_id=_str_or_none(record.get("sap_equipment_id")),
                transformer_id=_str_or_none(record.get("transformer_id")),
                feeder_id=_str_or_none(record.get("feeder_id")),
                multiplier=multiplier,
            )
            if asset_res.is_err:
                return Result.fail(asset_res.unwrap_err())
            save_res = await self._meter_assets.upsert_scd2(asset_res.unwrap())
            if save_res.is_err:
                return Result.fail(save_res.unwrap_err())
            return Result.ok(None)

        if entity_type is CanonicalSyncEntityType.SERVICE_ORDER:
            ext_id = _str_or_none(record.get("external_order_id"))
            sp_id = _str_or_none(record.get("service_point_id"))
            if ext_id is None or sp_id is None:
                return Result.fail(
                    DomainError(
                        code="MISSING_SERVICE_ORDER_KEYS",
                        message="ServiceOrder record requires external_order_id and service_point_id.",
                        remediation_hint="Include external_order_id and service_point_id fields.",
                        retryable=False,
                    )
                )
            req_at = _parse_datetime(record.get("requested_at_utc"), now)
            upd_at = max(req_at, _parse_datetime(record.get("updated_at_utc"), req_at))
            status = _parse_service_order_status(record.get("status"))
            completed_at = upd_at if status is ServiceOrderStatus.COMPLETED else None
            order_res = ServiceOrder.create(
                external_order_id=ext_id,
                service_point_id=sp_id,
                order_type=_parse_service_order_type(record.get("order_type")),
                status=status,
                requested_at_utc=req_at,
                updated_at_utc=upd_at,
                completed_at_utc=completed_at,
                meter_serial=_str_or_none(record.get("meter_serial")),
                premise_id=_str_or_none(record.get("premise_id")),
                correlation_id=correlation_id,
                payload=record,
            )
            if order_res.is_err:
                return Result.fail(order_res.unwrap_err())
            save_so = await self._service_orders.upsert(order_res.unwrap())
            if save_so.is_err:
                return Result.fail(save_so.unwrap_err())
            return Result.ok(None)

        if entity_type is CanonicalSyncEntityType.WORK_ORDER:
            ext_wo = _str_or_none(record.get("external_work_order_id"))
            sp_id = _str_or_none(record.get("service_point_id"))
            work_type = _str_or_default(record.get("work_type"), "METER_INSPECTION")
            if ext_wo is None or sp_id is None:
                return Result.fail(
                    DomainError(
                        code="MISSING_WORK_ORDER_KEYS",
                        message="WorkOrder record requires external_work_order_id and service_point_id.",
                        remediation_hint="Include external_work_order_id and service_point_id fields.",
                        retryable=False,
                    )
                )
            created_at = _parse_datetime(record.get("created_at_utc"), now)
            upd_at = max(created_at, _parse_datetime(record.get("updated_at_utc"), created_at))
            wo_status = _parse_work_order_status(record.get("status"))
            wo_completed = upd_at if wo_status is WorkOrderStatus.COMPLETED else None
            wo_res = WorkOrder.create(
                external_work_order_id=ext_wo,
                service_point_id=sp_id,
                work_type=work_type,
                status=wo_status,
                priority=_parse_work_order_priority(record.get("priority")),
                created_at_utc=created_at,
                updated_at_utc=upd_at,
                completed_at_utc=wo_completed,
                meter_serial=_str_or_none(record.get("meter_serial")),
                premise_id=_str_or_none(record.get("premise_id")),
                assigned_crew=_str_or_none(record.get("assigned_crew")),
                correlation_id=correlation_id,
                payload=record,
            )
            if wo_res.is_err:
                return Result.fail(wo_res.unwrap_err())
            save_wo = await self._work_orders.upsert(wo_res.unwrap())
            if save_wo.is_err:
                return Result.fail(save_wo.unwrap_err())
            return Result.ok(None)

        # INTERVAL_READING or other passive stream entities are acknowledged cleanly
        return Result.ok(None)

    @activity.defn(name="energy.execute_master_data_sync")
    async def execute_master_data_sync(self, cmd: MasterDataSyncInput) -> MasterDataSyncOutcomeDto:
        """Fetch or ingest master-data records, upsert canonical tables, and persist SyncRun."""
        now = self._clock().astimezone(UTC)
        connection = await self._connections.get_by_id(cmd.connection_id)
        if connection is None:
            raise_temporal_non_retryable_error(
                code="CONNECTION_NOT_FOUND",
                message=f"Connection '{cmd.connection_id}' was not found.",
            )
        entity = await self._connections.get_entity_by_id(cmd.connection_entity_id)
        if entity is None or entity.connection_id != connection.id:
            raise_temporal_non_retryable_error(
                code="CONNECTION_ENTITY_NOT_FOUND",
                message=(
                    f"Connection entity '{cmd.connection_entity_id}' was not found on "
                    f"connection '{cmd.connection_id}'."
                ),
            )

        existing_run = (
            await self._sync_runs.get_run_by_id(cmd.sync_run_id) if cmd.sync_run_id else None
        )
        wf_id: str | None = None
        if activity.in_activity():
            wf_id = activity.info().workflow_id
        run = (
            existing_run.mark_running(temporal_workflow_id=wf_id)
            if existing_run is not None
            else SyncRun.queued(
                connection_entity_id=entity.id,
                trigger_type=_parse_trigger_type(cmd.trigger_type),
                correlation_id=cmd.correlation_id,
                temporal_workflow_id=wf_id,
                now_utc=now,
            ).mark_running(temporal_workflow_id=wf_id)
        )
        run_save_res = await self._sync_runs.save_run(run)
        if run_save_res.is_err:
            err = run_save_res.unwrap_err()
            raise_temporal_retryable_error(
                code=err.code,
                message=err.message,
            )
        run = run_save_res.unwrap()

        next_cursor = entity.checkpoint_cursor
        records_fetched = 0
        records_synced = 0
        records_failed = 0
        first_error: str | None = None

        async def _ingest_records(batch_records: tuple[JsonDict, ...]) -> tuple[int, int, int]:
            nonlocal first_error
            fetched_n = len(batch_records)
            synced_n = 0
            failed_n = 0
            for rec in batch_records:
                res = await self._sync_single_record(
                    entity_type=entity.canonical_entity_type,
                    record=rec,
                    correlation_id=cmd.correlation_id,
                    now=now,
                )
                if res.is_ok:
                    synced_n += 1
                else:
                    failed_n += 1
                    rec_err = res.unwrap_err()
                    if first_error is None:
                        first_error = f"{rec_err.code}: {rec_err.message}"
                    logger.error(
                        "master_data_sync_record_failed",
                        connection_id=connection.id,
                        connection_entity_id=entity.id,
                        entity_type=entity.canonical_entity_type.value,
                        error_code=rec_err.code,
                        error_message=rec_err.message,
                    )
            return (fetched_n, synced_n, failed_n)

        if cmd.raw_event_audit_id:
            if self._raw_events is None:
                failed_run = run.mark_failed(
                    error_detail="RAW_EVENT_REPO_UNAVAILABLE: RawEventAuditRepositoryPort is not configured.",
                    completed_at_utc=self._clock().astimezone(UTC),
                )
                await self._sync_runs.save_run(failed_run)
                raise_temporal_non_retryable_error(
                    code="RAW_EVENT_REPO_UNAVAILABLE",
                    message="RawEventAuditRepositoryPort is required to load webhook Claim-Check payloads.",
                )
            raw_event = await self._raw_events.get_by_id(cmd.raw_event_audit_id)
            if raw_event is None or raw_event.request_payload_json is None:
                failed_run = run.mark_failed(
                    error_detail=f"RAW_EVENT_NOT_FOUND: RawEventAudit '{cmd.raw_event_audit_id}' not found.",
                    completed_at_utc=self._clock().astimezone(UTC),
                )
                await self._sync_runs.save_run(failed_run)
                raise_temporal_non_retryable_error(
                    code="RAW_EVENT_NOT_FOUND",
                    message=f"Webhook Claim-Check payload '{cmd.raw_event_audit_id}' was not found.",
                )
            raw_list = raw_event.request_payload_json.get("records")
            webhook_records: tuple[JsonDict, ...] = (
                tuple(item for item in raw_list if isinstance(item, dict))
                if isinstance(raw_list, list)
                else (raw_event.request_payload_json,)
            )
            f_n, s_n, err_n = await _ingest_records(webhook_records)
            records_fetched += f_n
            records_synced += s_n
            records_failed += err_n
            prog_res = await self._connections.record_entity_sync_progress(
                entity_id=entity.id,
                checkpoint_cursor=next_cursor,
                records_synced_delta=s_n,
                synced_at_utc=self._clock().astimezone(UTC),
            )
            if prog_res.is_err:
                raise_temporal_retryable_error(
                    code=prog_res.unwrap_err().code,
                    message=prog_res.unwrap_err().message,
                )
        else:
            headers_res = resolve_connection_auth_headers(
                auth_type=connection.auth_type,
                secret_ref=connection.secret_ref,
                secret_provider=self._secrets,
            )
            if headers_res.is_err:
                err = headers_res.unwrap_err()
                failed_run = run.mark_failed(
                    error_detail=f"{err.code}: {err.message}",
                    completed_at_utc=self._clock().astimezone(UTC),
                )
                await self._sync_runs.save_run(failed_run)
                if err.retryable:
                    raise_temporal_retryable_error(code=err.code, message=err.message)
                return MasterDataSyncOutcomeDto(
                    sync_run_id=failed_run.id,
                    connection_id=connection.id,
                    connection_entity_id=entity.id,
                    status=SyncRunStatus.FAILED.value,
                    records_fetched=0,
                    records_synced=0,
                    records_failed=0,
                    next_cursor=next_cursor,
                    error_detail=failed_run.error_detail,
                )
            auth_headers = headers_res.unwrap() or None

            for page_idx in range(self._max_pages_per_run):
                if activity.in_activity():
                    activity.heartbeat(f"page:{page_idx + 1}:cursor:{next_cursor or 'start'}")
                batch_res = await self._discovery.fetch_entity_batch(
                    connection.endpoint_url,
                    entity_name=entity.source_entity_name,
                    cursor=next_cursor,
                    headers=auth_headers,
                )
                if batch_res.is_err:
                    err = batch_res.unwrap_err()
                    failed_run = run.mark_failed(
                        error_detail=f"{err.code}: {err.message}",
                        records_fetched=records_fetched,
                        records_synced=records_synced,
                        records_failed=records_failed,
                        completed_at_utc=self._clock().astimezone(UTC),
                    )
                    await self._sync_runs.save_run(failed_run)
                    if err.retryable:
                        raise_temporal_retryable_error(code=err.code, message=err.message)
                    return MasterDataSyncOutcomeDto(
                        sync_run_id=failed_run.id,
                        connection_id=connection.id,
                        connection_entity_id=entity.id,
                        status=SyncRunStatus.FAILED.value,
                        records_fetched=records_fetched,
                        records_synced=records_synced,
                        records_failed=records_failed,
                        next_cursor=next_cursor,
                        error_detail=failed_run.error_detail,
                    )
                page = batch_res.unwrap()
                f_n, s_n, err_n = await _ingest_records(page.records)
                records_fetched += f_n
                records_synced += s_n
                records_failed += err_n
                prior_cursor = next_cursor
                if page.next_cursor is not None:
                    next_cursor = page.next_cursor
                prog_res = await self._connections.record_entity_sync_progress(
                    entity_id=entity.id,
                    checkpoint_cursor=next_cursor,
                    records_synced_delta=s_n,
                    synced_at_utc=self._clock().astimezone(UTC),
                )
                if prog_res.is_err:
                    raise_temporal_retryable_error(
                        code=prog_res.unwrap_err().code,
                        message=prog_res.unwrap_err().message,
                    )
                if (
                    not page.has_more
                    or page.next_cursor is None
                    or page.next_cursor == prior_cursor
                ):
                    break

        finished_at = self._clock().astimezone(UTC)

        if records_fetched > 0 and records_synced == 0 and records_failed > 0:
            final_run = run.mark_failed(
                error_detail=first_error or "All fetched records failed validation.",
                records_fetched=records_fetched,
                records_synced=0,
                records_failed=records_failed,
                completed_at_utc=finished_at,
            )
        else:
            final_run = run.mark_completed(
                records_fetched=records_fetched,
                records_synced=records_synced,
                records_failed=records_failed,
                completed_at_utc=finished_at,
            )
        await self._sync_runs.save_run(final_run)

        logger.info(
            "master_data_sync_completed",
            sync_run_id=final_run.id,
            connection_id=connection.id,
            connection_entity_id=entity.id,
            status=final_run.status.value,
            records_fetched=records_fetched,
            records_synced=records_synced,
            records_failed=records_failed,
        )
        return MasterDataSyncOutcomeDto(
            sync_run_id=final_run.id,
            connection_id=connection.id,
            connection_entity_id=entity.id,
            status=final_run.status.value,
            records_fetched=records_fetched,
            records_synced=records_synced,
            records_failed=records_failed,
            next_cursor=next_cursor,
            error_detail=final_run.error_detail,
        )


__all__ = ["MasterDataSyncActivities"]
