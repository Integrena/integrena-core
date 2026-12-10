"""Connection Entity Sync Temporal activity orchestrating auth, pagination, and per-entity ingestors."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

import structlog
from temporalio import activity

from canonical import (
    ConnectionRepositoryPort,
    RawEventAuditRepositoryPort,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
    SyncTriggerType,
)
from connectors.discovery import EntityDiscoveryPort, resolve_connection_auth
from connectors.transports import DistributedOAuth2TokenManager, HttpAuthExpiredError
from energy.activities._errors import raise_for_domain_error
from energy.activities.ingestors import EntityRecordIngestorRegistry
from energy.contracts import ConnectionEntitySyncInput, ConnectionEntitySyncOutcomeDto
from secret_store import SecretProviderPort
from security import scrub_string_value
from seedwork import JsonDict, Result
from temporal import ActivityQueueTarget, activity_tier, raise_temporal_non_retryable_error

logger = structlog.get_logger(__name__)

MAX_SYNC_PAGES_PER_RUN = 20


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _parse_trigger_type(raw: str) -> SyncTriggerType:
    norm = raw.strip().upper()
    for member in SyncTriggerType:
        if member.value == norm:
            return member
    return SyncTriggerType.MANUAL


class ConnectionEntitySyncActivities:
    """Dependency-injected Temporal activity handler for ``energy.ConnectionEntitySyncWorkflow``.

    Handles connection credentials, cursor pagination, Temporal heartbeats, and SyncRun lifecycle
    while delegating record normalization & canonical table upserts to entity-specific Strategy
    ingestors registered in ``EntityRecordIngestorRegistry``.
    """

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        sync_run_repo: SyncRunRepositoryPort,
        discovery_connector: EntityDiscoveryPort,
        ingestor_registry: EntityRecordIngestorRegistry,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        secret_provider: SecretProviderPort | None = None,
        oauth2_token_manager: DistributedOAuth2TokenManager | None = None,
        max_pages_per_run: int = MAX_SYNC_PAGES_PER_RUN,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._connections = connection_repo
        self._sync_runs = sync_run_repo
        self._discovery = discovery_connector
        self._ingestors = ingestor_registry
        self._raw_events = raw_event_repo
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._max_pages_per_run = max(1, max_pages_per_run)
        self._clock = clock

    async def _save_failed_run_best_effort(self, failed_run: SyncRun) -> None:
        save_res = await self._sync_runs.save_run(failed_run)
        if save_res.is_err:
            err = save_res.unwrap_err()
            logger.error(
                "connection_entity_sync_failed_run_persist_error",
                sync_run_id=failed_run.id,
                error_code=err.code,
                error_message=err.message,
            )

    async def _fail_queued_run_if_present(
        self,
        *,
        sync_run_id: str | None,
        error_detail: str,
        completed_at_utc: datetime,
    ) -> None:
        if not sync_run_id:
            return
        existing = await self._sync_runs.get_run_by_id(sync_run_id)
        if existing is None:
            return
        failed = existing.mark_failed(
            error_detail=error_detail,
            completed_at_utc=completed_at_utc,
        )
        await self._save_failed_run_best_effort(failed)

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.execute_connection_entity_sync")
    async def execute_connection_entity_sync(
        self, cmd: ConnectionEntitySyncInput
    ) -> ConnectionEntitySyncOutcomeDto:
        """Fetch or ingest records for a configured connection entity and persist SyncRun."""
        now = self._clock().astimezone(UTC)
        connection = await self._connections.get_by_id(cmd.connection_id)
        if connection is None:
            msg = f"Connection '{cmd.connection_id}' was not found."
            await self._fail_queued_run_if_present(
                sync_run_id=cmd.sync_run_id,
                error_detail=f"CONNECTION_NOT_FOUND: {msg}",
                completed_at_utc=now,
            )
            raise_temporal_non_retryable_error(
                code="CONNECTION_NOT_FOUND",
                message=msg,
            )
        entity = await self._connections.get_entity_by_id(cmd.connection_entity_id)
        if entity is None or entity.connection_id != connection.id:
            msg = (
                f"Connection entity '{cmd.connection_entity_id}' was not found on "
                f"connection '{cmd.connection_id}'."
            )
            await self._fail_queued_run_if_present(
                sync_run_id=cmd.sync_run_id,
                error_detail=f"CONNECTION_ENTITY_NOT_FOUND: {msg}",
                completed_at_utc=now,
            )
            raise_temporal_non_retryable_error(
                code="CONNECTION_ENTITY_NOT_FOUND",
                message=msg,
            )

        ingestor = self._ingestors.resolve(entity.canonical_entity_type)
        if ingestor is None:
            msg = (
                f"No record ingestor registered for canonical entity type "
                f"'{entity.canonical_entity_type.value}'."
            )
            await self._fail_queued_run_if_present(
                sync_run_id=cmd.sync_run_id,
                error_detail=f"UNSUPPORTED_SYNC_ENTITY_TYPE: {msg}",
                completed_at_utc=now,
            )
            raise_temporal_non_retryable_error(
                code="UNSUPPORTED_SYNC_ENTITY_TYPE",
                message=msg,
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
            raise_for_domain_error(run_save_res.unwrap_err())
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
                res = await ingestor.ingest_record(
                    record=rec,
                    correlation_id=cmd.correlation_id,
                    now_utc=now,
                )
                if res.is_ok:
                    synced_n += 1
                else:
                    rec_err = res.unwrap_err()
                    if rec_err.retryable is True:
                        raise_for_domain_error(rec_err)
                    failed_n += 1
                    safe_rec_message = scrub_string_value(rec_err.message)
                    if first_error is None:
                        first_error = f"{rec_err.code}: {safe_rec_message}"
                    logger.error(
                        "connection_entity_sync_record_failed",
                        connection_id=connection.id,
                        connection_entity_id=entity.id,
                        entity_type=entity.canonical_entity_type.value,
                        error_code=rec_err.code,
                        error_message=safe_rec_message,
                    )
            return (fetched_n, synced_n, failed_n)

        if cmd.raw_event_audit_id:
            if self._raw_events is None:
                failed_run = run.mark_failed(
                    error_detail="RAW_EVENT_REPO_UNAVAILABLE: RawEventAuditRepositoryPort is not configured.",
                    completed_at_utc=self._clock().astimezone(UTC),
                )
                await self._save_failed_run_best_effort(failed_run)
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
                await self._save_failed_run_best_effort(failed_run)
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
                raise_for_domain_error(prog_res.unwrap_err())
        else:
            auth_res = await resolve_connection_auth(
                connection_id=connection.id,
                auth_type=connection.auth_type,
                secret_ref=connection.secret_ref,
                secret_provider=self._secrets,
                oauth2_token_manager=self._oauth2_tokens,
            )
            if auth_res.is_err:
                err = auth_res.unwrap_err()
                safe_message = scrub_string_value(err.message)
                if err.retryable is True:
                    logger.warning(
                        "connection_entity_sync_auth_retrying",
                        connection_id=connection.id,
                        connection_entity_id=entity.id,
                        sync_run_id=run.id,
                        error_code=err.code,
                        error_message=safe_message,
                    )
                    raise_for_domain_error(err)
                failed_run = run.mark_failed(
                    error_detail=f"{err.code}: {safe_message}",
                    completed_at_utc=self._clock().astimezone(UTC),
                )
                await self._save_failed_run_best_effort(failed_run)
                return ConnectionEntitySyncOutcomeDto(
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
            resolved_auth = auth_res.unwrap()
            auth_headers: dict[str, str] | None = resolved_auth.headers or None
            oauth2_cfg = resolved_auth.oauth2_config
            active_access_token = resolved_auth.access_token

            for page_idx in range(self._max_pages_per_run):
                if activity.in_activity():
                    activity.heartbeat(f"page:{page_idx + 1}:cursor:{next_cursor or 'start'}")
                batch_res = await self._discovery.fetch_entity_batch(
                    connection.endpoint_url,
                    entity_name=entity.source_entity_name,
                    cursor=next_cursor,
                    headers=auth_headers,
                )
                if (
                    batch_res.is_err
                    and isinstance(batch_res.unwrap_err(), HttpAuthExpiredError)
                    and oauth2_cfg is not None
                    and self._oauth2_tokens is not None
                    and active_access_token is not None
                ):
                    # Reactive 401 single-replay: coordinate cross-worker rotation once, then retry page.
                    rot_res = await self._oauth2_tokens.refresh_if_unchanged(
                        oauth2_cfg,
                        stale_access_token=active_access_token,
                    )
                    if rot_res.is_ok:
                        rotated = rot_res.unwrap()
                        active_access_token = rotated.access_token
                        auth_headers = {
                            **(auth_headers or {}),
                            "Authorization": f"{rotated.token_type} {rotated.access_token}",
                        }
                        batch_res = await self._discovery.fetch_entity_batch(
                            connection.endpoint_url,
                            entity_name=entity.source_entity_name,
                            cursor=next_cursor,
                            headers=auth_headers,
                        )
                    else:
                        batch_res = Result.fail(rot_res.unwrap_err())
                if batch_res.is_err:
                    err = batch_res.unwrap_err()
                    safe_message = scrub_string_value(err.message)
                    if err.retryable is True:
                        logger.warning(
                            "connection_entity_sync_batch_retrying",
                            connection_id=connection.id,
                            connection_entity_id=entity.id,
                            sync_run_id=run.id,
                            cursor=next_cursor,
                            error_code=err.code,
                            error_message=safe_message,
                        )
                        raise_for_domain_error(err)
                    failed_run = run.mark_failed(
                        error_detail=f"{err.code}: {safe_message}",
                        records_fetched=records_fetched,
                        records_synced=records_synced,
                        records_failed=records_failed,
                        completed_at_utc=self._clock().astimezone(UTC),
                    )
                    await self._save_failed_run_best_effort(failed_run)
                    return ConnectionEntitySyncOutcomeDto(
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
                # Zero-Loss invariant: never advance checkpoint_cursor past a page with failed records.
                if err_n == 0 and page.next_cursor is not None:
                    next_cursor = page.next_cursor
                prog_res = await self._connections.record_entity_sync_progress(
                    entity_id=entity.id,
                    checkpoint_cursor=next_cursor,
                    records_synced_delta=s_n,
                    synced_at_utc=self._clock().astimezone(UTC),
                )
                if prog_res.is_err:
                    raise_for_domain_error(prog_res.unwrap_err())
                if (
                    err_n > 0
                    or not page.has_more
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
        final_save_res = await self._sync_runs.save_run(final_run)
        if final_save_res.is_err:
            err = final_save_res.unwrap_err()
            logger.error(
                "connection_entity_sync_finalize_failed",
                sync_run_id=final_run.id,
                connection_id=connection.id,
                connection_entity_id=entity.id,
                error_code=err.code,
                error_message=err.message,
            )
            raise_for_domain_error(err)

        logger.info(
            "connection_entity_sync_completed",
            sync_run_id=final_run.id,
            connection_id=connection.id,
            connection_entity_id=entity.id,
            entity_type=entity.canonical_entity_type.value,
            status=final_run.status.value,
            records_fetched=records_fetched,
            records_synced=records_synced,
            records_failed=records_failed,
        )
        return ConnectionEntitySyncOutcomeDto(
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


__all__ = ["ConnectionEntitySyncActivities"]
