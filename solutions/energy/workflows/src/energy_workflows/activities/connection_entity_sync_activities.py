"""Connection Entity Sync Temporal activity orchestrating auth, pagination, and per-entity ingestors."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from typing import Never

import structlog
from temporalio import activity

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from connections import (
    ConnectionRepositoryPort,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
    SyncStrategy,
    SyncTriggerType,
    resolve_connection_auth,
)
from energy_connectors.discovery import EntityDiscoveryPort
from energy_workflows.activities._errors import raise_for_domain_error
from energy_workflows.activities.ingestors import EntityRecordIngestorRegistry
from energy_workflows.contracts import (
    ConnectionEntitySyncInput,
    ConnectionEntitySyncOutcomeDto,
)
from http_client import (
    DistributedOAuth2TokenManager,
    HttpAuthExpiredError,
)
from secret_store import SecretProviderPort
from security import scrub_string_value
from seedwork import JsonDict, Result
from storage import (
    ObjectStoragePort,
    StorageLayer,
)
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


def _parse_sync_strategy(raw: str | None, fallback: SyncStrategy) -> SyncStrategy:
    if raw is None or not raw.strip():
        return fallback
    norm = raw.strip().upper()
    for member in SyncStrategy:
        if member.value == norm:
            return member
    return fallback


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
        object_storage: ObjectStoragePort | None = None,
        secret_provider: SecretProviderPort | None = None,
        oauth2_token_manager: DistributedOAuth2TokenManager | None = None,
        mtls_configured: bool = False,
        max_pages_per_run: int = MAX_SYNC_PAGES_PER_RUN,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._connections = connection_repo
        self._sync_runs = sync_run_repo
        self._discovery = discovery_connector
        self._ingestors = ingestor_registry
        self._raw_events = raw_event_repo
        self._object_storage = object_storage
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured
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

    async def _fail_run_and_raise(
        self,
        run: SyncRun,
        *,
        code: str,
        message: str,
        records_fetched: int = 0,
        records_synced: int = 0,
        records_failed: int = 0,
    ) -> Never:
        failed_run = run.mark_failed(
            error_detail=f"{code}: {scrub_string_value(message)}",
            records_fetched=records_fetched,
            records_synced=records_synced,
            records_failed=records_failed,
            completed_at_utc=self._clock().astimezone(UTC),
        )
        await self._save_failed_run_best_effort(failed_run)
        raise_temporal_non_retryable_error(code=code, message=message)

    async def _mark_raw_event_normalized(self, raw_event: RawEventAudit) -> None:
        if self._raw_events is None or not raw_event.can_transition_to(RawEventStatus.NORMALIZED):
            return
        norm_res = raw_event.mark_normalized(processed_at_utc=self._clock().astimezone(UTC))
        if norm_res.is_ok:
            save_raw_res = await self._raw_events.save(norm_res.unwrap())
            if save_raw_res.is_err:
                raw_err = save_raw_res.unwrap_err()
                logger.error(
                    "connection_entity_raw_event_status_save_failed",
                    raw_event_id=raw_event.id,
                    error_code=raw_err.code,
                    error_message=scrub_string_value(raw_err.message),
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
                f"'{entity.canonical_entity_type}'."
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

        wf_id: str | None = None
        if activity.in_activity():
            wf_id = activity.info().workflow_id
        lookup_run_id = cmd.sync_run_id
        deterministic_run_id: str | None = None
        if lookup_run_id is None and wf_id is not None:
            stable_suffix = hashlib.sha256(f"{wf_id}:{entity.id}".encode()).hexdigest()[:20]
            deterministic_run_id = f"ig_run_{stable_suffix}"
            lookup_run_id = deterministic_run_id
        existing_run = await self._sync_runs.get_run_by_id(lookup_run_id) if lookup_run_id else None
        effective_strategy = _parse_sync_strategy(cmd.sync_strategy, entity.sync_strategy)
        if existing_run is not None:
            run = existing_run.mark_running(temporal_workflow_id=wf_id)
        else:
            queued = SyncRun.queued(
                connection_entity_id=entity.id,
                trigger_type=_parse_trigger_type(cmd.trigger_type),
                correlation_id=cmd.correlation_id,
                sync_strategy=effective_strategy,
                temporal_workflow_id=wf_id,
                now_utc=now,
            )
            if deterministic_run_id is not None:
                queued = replace(queued, id=deterministic_run_id)
            run = queued.mark_running(temporal_workflow_id=wf_id)
        run_save_res = await self._sync_runs.save_run(run)
        if run_save_res.is_err:
            raise_for_domain_error(run_save_res.unwrap_err())
        run = run_save_res.unwrap()

        next_cursor = (
            None if effective_strategy is SyncStrategy.FULL_REFRESH else entity.checkpoint_cursor
        )
        records_fetched = 0
        records_synced = 0
        records_failed = 0
        first_error: str | None = None

        async def _ingest_records(
            batch_records: tuple[JsonDict, ...],
            *,
            source_event_id: str | None = None,
        ) -> tuple[int, int, int]:
            nonlocal first_error
            fetched_n = len(batch_records)
            synced_n = 0
            failed_n = 0
            for rec in batch_records:
                res = await ingestor.ingest_record(
                    record=rec,
                    correlation_id=cmd.correlation_id,
                    now_utc=now,
                    source_connection_id=connection.id,
                    source_event_id=source_event_id,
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
                        entity_type=entity.canonical_entity_type,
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
            if raw_event is None or (
                raw_event.request_payload_json is None and raw_event.bronze_uri is None
            ):
                failed_run = run.mark_failed(
                    error_detail=f"RAW_EVENT_NOT_FOUND: RawEventAudit '{cmd.raw_event_audit_id}' not found.",
                    completed_at_utc=self._clock().astimezone(UTC),
                )
                await self._save_failed_run_best_effort(failed_run)
                raise_temporal_non_retryable_error(
                    code="RAW_EVENT_NOT_FOUND",
                    message=f"Webhook Claim-Check payload '{cmd.raw_event_audit_id}' was not found.",
                )
            raw_payload = raw_event.request_payload_json
            if raw_payload is None and raw_event.bronze_uri is not None:
                if self._object_storage is None:
                    await self._fail_run_and_raise(
                        run,
                        code="OBJECT_STORAGE_UNAVAILABLE",
                        message="ObjectStoragePort is required to load spilled Claim-Check payloads.",
                    )
                bytes_res = await self._object_storage.get_bytes(raw_event.bronze_uri)
                if bytes_res.is_err:
                    err = bytes_res.unwrap_err()
                    if not err.retryable:
                        await self._fail_run_and_raise(run, code=err.code, message=err.message)
                    raise_for_domain_error(err)
                try:
                    decoded = json.loads(bytes_res.unwrap().decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    await self._fail_run_and_raise(
                        run,
                        code="CORRUPT_RAW_EVENT_PAYLOAD",
                        message=(
                            f"Spilled RawEventAudit '{raw_event.id}' contains invalid UTF-8 or JSON: "
                            f"{exc}"
                        ),
                    )
                if isinstance(decoded, dict):
                    raw_payload = decoded
                elif isinstance(decoded, list):
                    raw_payload = {"records": decoded}
                else:
                    await self._fail_run_and_raise(
                        run,
                        code="CORRUPT_RAW_EVENT_PAYLOAD",
                        message=(
                            f"Spilled RawEventAudit '{raw_event.id}' must decode to a JSON "
                            f"object or array, got {type(decoded).__name__}."
                        ),
                    )
            if raw_payload is None:
                await self._fail_run_and_raise(
                    run,
                    code="RAW_EVENT_NOT_FOUND",
                    message=f"Webhook Claim-Check payload '{cmd.raw_event_audit_id}' is empty.",
                )
            raw_list = raw_payload.get("records")
            malformed_count = 0
            if isinstance(raw_list, list):
                valid_items: list[JsonDict] = []
                for idx, item in enumerate(raw_list):
                    if isinstance(item, dict):
                        valid_items.append(item)
                    else:
                        malformed_count += 1
                        if first_error is None:
                            first_error = f"INVALID_WEBHOOK_RECORD: Item at index {idx} must be a JSON object."
                        logger.error(
                            "connection_entity_sync_malformed_webhook_record",
                            connection_id=connection.id,
                            connection_entity_id=entity.id,
                            raw_event_id=raw_event.id,
                            record_index=idx,
                            actual_type=type(item).__name__,
                        )
                webhook_records: tuple[JsonDict, ...] = tuple(valid_items)
            else:
                webhook_records = (raw_payload,)
            f_n, s_n, err_n = await _ingest_records(
                webhook_records,
                source_event_id=raw_event.id,
            )
            f_n += malformed_count
            err_n += malformed_count
            if err_n == 0:
                await self._mark_raw_event_normalized(raw_event)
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
                mtls_configured=self._mtls_configured,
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
            auth_headers: Mapping[str, str] | None = resolved_auth.headers or None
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
                prior_cursor = next_cursor
                page_event: RawEventAudit | None = None
                if self._raw_events is not None and page.records:
                    envelope: JsonDict = {
                        "connection_id": connection.id,
                        "entity_name": entity.source_entity_name,
                        "canonical_entity_type": entity.canonical_entity_type,
                        "cursor": prior_cursor,
                        "records": list(page.records),
                    }
                    encoded_bytes = json.dumps(
                        envelope, sort_keys=True, separators=(",", ":")
                    ).encode("utf-8")
                    byte_len = len(encoded_bytes)
                    sha256_hex = hashlib.sha256(encoded_bytes).hexdigest()
                    cursor_token = hashlib.sha256(
                        f"{prior_cursor or 'start'}:{sha256_hex}".encode()
                    ).hexdigest()[:16]
                    dedup_key = f"{run.id}:{cursor_token}"
                    existing_audit = await self._raw_events.get_by_dedup_key(
                        source_system=connection.slug,
                        event_type=entity.canonical_entity_type,
                        external_dedup_key=dedup_key,
                    )
                    if existing_audit is not None:
                        page_event = existing_audit
                    else:
                        inline_json: JsonDict | None = envelope
                        spilled_uri: str | None = None
                        if byte_len > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES:
                            if self._object_storage is None:
                                await self._fail_run_and_raise(
                                    run,
                                    code="OBJECT_STORAGE_UNAVAILABLE",
                                    message=(
                                        f"Sync page payload ({byte_len} bytes) exceeds inline limit "
                                        "and ObjectStoragePort is not configured."
                                    ),
                                    records_fetched=records_fetched,
                                    records_synced=records_synced,
                                    records_failed=records_failed,
                                )
                            put_res = await self._object_storage.put_partitioned(
                                layer=StorageLayer.CLAIM_CHECK,
                                stream_name=f"conn-{connection.slug}",
                                batch_id=f"{run.id}-{cursor_token}",
                                data=encoded_bytes,
                                extension="json",
                                content_type="application/json",
                                partition_date_utc=now,
                            )
                            if put_res.is_err:
                                put_err = put_res.unwrap_err()
                                if not put_err.retryable:
                                    await self._fail_run_and_raise(
                                        run,
                                        code=put_err.code,
                                        message=put_err.message,
                                        records_fetched=records_fetched,
                                        records_synced=records_synced,
                                        records_failed=records_failed,
                                    )
                                raise_for_domain_error(put_err)
                            spilled_uri = put_res.unwrap()
                            inline_json = None
                        raw_res = RawEventAudit.received(
                            source_system=connection.slug,
                            event_type=entity.canonical_entity_type,
                            payload_sha256=sha256_hex,
                            payload_bytes=byte_len,
                            received_at_utc=self._clock().astimezone(UTC),
                            external_dedup_key=dedup_key,
                            correlation_id=cmd.correlation_id,
                            http_status_code=200,
                            request_payload_json=inline_json,
                            bronze_uri=spilled_uri,
                        )
                        if raw_res.is_err:
                            raw_err = raw_res.unwrap_err()
                            await self._fail_run_and_raise(
                                run,
                                code=raw_err.code,
                                message=raw_err.message,
                                records_fetched=records_fetched,
                                records_synced=records_synced,
                                records_failed=records_failed,
                            )
                        save_raw = await self._raw_events.save(raw_res.unwrap())
                        if save_raw.is_err:
                            save_err = save_raw.unwrap_err()
                            if not save_err.retryable:
                                await self._fail_run_and_raise(
                                    run,
                                    code=save_err.code,
                                    message=save_err.message,
                                    records_fetched=records_fetched,
                                    records_synced=records_synced,
                                    records_failed=records_failed,
                                )
                            raise_for_domain_error(save_err)
                        page_event = save_raw.unwrap()
                f_n, s_n, err_n = await _ingest_records(
                    page.records,
                    source_event_id=page_event.id if page_event is not None else None,
                )
                if page_event is not None and err_n == 0:
                    await self._mark_raw_event_normalized(page_event)
                records_fetched += f_n
                records_synced += s_n
                records_failed += err_n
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

        if records_failed > 0 and records_synced == 0:
            final_run = run.mark_failed(
                error_detail=first_error or "All fetched records failed validation.",
                records_fetched=records_fetched,
                records_synced=0,
                records_failed=records_failed,
                completed_at_utc=finished_at,
            )
        elif records_failed > 0:
            final_run = run.mark_partial(
                error_detail=first_error
                or "One or more records failed ingestion; pagination halted.",
                records_fetched=records_fetched,
                records_synced=records_synced,
                records_failed=records_failed,
                completed_at_utc=finished_at,
            )
        else:
            final_run = run.mark_completed(
                records_fetched=records_fetched,
                records_synced=records_synced,
                records_failed=0,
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
            entity_type=entity.canonical_entity_type,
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
