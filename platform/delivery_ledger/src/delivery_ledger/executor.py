"""Two-Phase Outbound Delivery Ledger Executor preventing duplicate side effects across external systems."""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

import structlog

from delivery_ledger.domain import (
    DEFAULT_DELIVERY_LEASE_SECONDS,
    INLINE_DELIVERY_PAYLOAD_MAX_BYTES,
    DeliveryClaimOutcome,
    DeliveryExecutionRequest,
    DeliveryLedgerEntry,
    DeliveryLedgerIdPrefix,
    DeliveryReceipt,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from delivery_ledger.ports import DeliveryExecutorPort, DeliveryLedgerRepositoryPort
from security import scrub_json_dict, scrub_string_value, scrub_xml_secrets
from seedwork import ConflictError, DomainError, JsonDict, Result, TransientError, generate_id
from storage.ports import CompressionCodec, ObjectStoragePort, StorageLayer

logger = structlog.get_logger(__name__)

_XML_EXTENSIONS: frozenset[str] = frozenset({"xml", "soap"})
_JSON_EXTENSIONS: frozenset[str] = frozenset({"json", "ndjson"})
_TEXT_EXTENSIONS: frozenset[str] = frozenset({"txt", "csv", "tsv", "log"})


def _scrub_raw_payload_bytes(payload_bytes: bytes, extension: str) -> bytes:
    """Scrub secrets from text/XML/JSON outbound bytes before spilling to StorageLayer.AUDIT."""
    ext = extension.strip().lower().lstrip(".")
    if ext in _XML_EXTENSIONS:
        return scrub_xml_secrets(payload_bytes.decode("utf-8", errors="replace")).encode("utf-8")
    if ext in _JSON_EXTENSIONS:
        decoded = payload_bytes.decode("utf-8", errors="replace")
        try:
            parsed: object = json.loads(decoded)
        except ValueError:
            return scrub_string_value(decoded).encode("utf-8")
        if isinstance(parsed, dict):
            return json.dumps(scrub_json_dict(parsed), sort_keys=True).encode("utf-8")
        return scrub_string_value(decoded).encode("utf-8")
    if ext in _TEXT_EXTENSIONS:
        return scrub_string_value(payload_bytes.decode("utf-8", errors="replace")).encode("utf-8")
    return payload_bytes


class TwoPhaseDeliveryExecutor(DeliveryExecutorPort):
    """Ironclad Two-Phase Delivery Ledger wrapper (Phase 1 Claim -> Send -> Phase 2 Finalize).

    - Performs ZERO storage or network I/O before Phase 1 claim succeeds and commits.
    - Spills >100 KiB audit payloads AFTER Phase 1 claim using the authoritative ``entry.id``
      so ``RECLAIMED_AFTER_FAILURE`` never diverges from the persisted audit object URI.
    - Distinguishes pre-send audit spill failures (zero external side effects -> ``RETRYING``)
      from mid-``send_fn`` cancellation or unexpected exceptions (uncertain external side effect ->
      row remains ``IN_FLIGHT`` until lease expiry triggers reconciliation, preventing duplicates).
    - Supports an explicit ``commit_fn`` hook to commit Phase 1 before external network I/O and
      commit Phase 2 independently (zero DB locks held during HTTP/SOAP calls).
    """

    def __init__(
        self,
        ledger_repo: DeliveryLedgerRepositoryPort,
        *,
        audit_storage: ObjectStoragePort | None = None,
        commit_fn: Callable[[], Awaitable[None]] | None = None,
        inline_max_bytes: int = INLINE_DELIVERY_PAYLOAD_MAX_BYTES,
        lease_seconds: int = DEFAULT_DELIVERY_LEASE_SECONDS,
    ) -> None:
        if inline_max_bytes <= 0:
            raise ValueError("inline_max_bytes must be positive")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        self._ledger = ledger_repo
        self._audit_storage = audit_storage
        self._commit_fn = commit_fn
        self._inline_max_bytes = inline_max_bytes
        self._lease_seconds = lease_seconds

    async def _commit_if_configured(self) -> None:
        if self._commit_fn is not None:
            await self._commit_fn()

    async def _prepare_response_payload(
        self,
        *,
        delivery_id: str,
        target_system: str,
        response_payload: JsonDict | None,
        now_utc: datetime,
    ) -> JsonDict | None:
        if response_payload is None:
            return None
        scrubbed = scrub_json_dict(response_payload)
        encoded = json.dumps(scrubbed, sort_keys=True).encode("utf-8")
        if len(encoded) <= self._inline_max_bytes:
            return scrubbed
        if self._audit_storage is not None:
            put_res = await self._audit_storage.put_partitioned(
                layer=StorageLayer.AUDIT,
                stream_name=f"outbound_response_{target_system}",
                batch_id=delivery_id,
                data=encoded,
                extension="json",
                compression=CompressionCodec.ZSTD,
                content_type="application/json",
                partition_date_utc=now_utc,
            )
            if put_res.is_ok:
                return {
                    "_response_spilled": True,
                    "response_audit_uri": put_res.unwrap(),
                    "response_bytes": len(encoded),
                }
            logger.error(
                "delivery_ledger_response_spill_failed",
                delivery_id=delivery_id,
                target_system=target_system,
                error_code=put_res.unwrap_err().code,
            )
        return {
            "_response_truncated": True,
            "response_bytes": len(encoded),
            "response_sha256": hashlib.sha256(encoded).hexdigest(),
        }

    async def _mark_pre_send_retrying(
        self,
        *,
        entry: DeliveryLedgerEntry,
        error_code: str,
        error_detail: str,
    ) -> None:
        """Transition an IN_FLIGHT row to RETRYING when a pre-send step fails before network I/O."""
        retry_now = max(datetime.now(UTC), entry.created_at_utc, entry.updated_at_utc)
        retrying_res = entry.mark_retrying(
            error_code=error_code,
            error_detail=scrub_string_value(error_detail),
            updated_at_utc=retry_now,
            outbound_payload_uri=entry.outbound_payload_uri,
        )
        if retrying_res.is_err:
            logger.error(
                "delivery_ledger_pre_send_transition_failed",
                delivery_id=entry.id,
                target_system=entry.target_system,
                error_code=retrying_res.unwrap_err().code,
            )
            return
        upd_res = await self._ledger.update_final(retrying_res.unwrap())
        if upd_res.is_err:
            logger.error(
                "delivery_ledger_pre_send_finalize_failed",
                delivery_id=entry.id,
                target_system=entry.target_system,
                error_code=upd_res.unwrap_err().code,
            )
            return
        await self._commit_if_configured()

    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        now = datetime.now(UTC)
        normalized_target_system = request.target_system.strip().lower()
        payload_sha256 = hashlib.sha256(request.payload_bytes).hexdigest()
        scrubbed_req: JsonDict | None = (
            scrub_json_dict(request.request_payload_json)
            if request.request_payload_json is not None
            else None
        )
        encoded_req: bytes | None = (
            json.dumps(scrubbed_req, sort_keys=True).encode("utf-8")
            if scrubbed_req is not None
            else None
        )

        delivery_id = generate_id(DeliveryLedgerIdPrefix.DELIVERY_LEDGER)
        inline_req: JsonDict | None = None
        outbound_uri = request.outbound_payload_uri
        needs_audit_spill = False
        spill_bytes: bytes | None = None
        spill_extension = request.payload_extension
        spill_content_type = (
            "application/json"
            if request.payload_extension.strip().lower() == "json"
            else "application/octet-stream"
        )

        # Evaluate inline cap against serialized scrubbed JSON when present so compact
        # Claim-Check metadata summaries stay inline without double-spilling to audit/.
        if encoded_req is not None and len(encoded_req) <= self._inline_max_bytes:
            inline_req = scrubbed_req
        elif outbound_uri is None and self._audit_storage is not None:
            inline_req = {
                "_audit_spill_pending": True,
                "payload_bytes": (
                    len(encoded_req) if encoded_req is not None else len(request.payload_bytes)
                ),
                "payload_sha256": payload_sha256,
            }
            needs_audit_spill = True
            if encoded_req is not None:
                spill_bytes = encoded_req
                spill_extension = "json"
                spill_content_type = "application/json"
            else:
                spill_bytes = _scrub_raw_payload_bytes(
                    request.payload_bytes, request.payload_extension
                )
        elif outbound_uri is None:
            inline_req = {
                "_payload_omitted": True,
                "payload_bytes": len(request.payload_bytes),
                "payload_sha256": payload_sha256,
            }

        draft_res = DeliveryLedgerEntry.in_flight(
            idempotency_key=request.idempotency_key,
            target_system=normalized_target_system,
            transport=request.transport,
            source_ref_type=request.source_ref_type,
            source_ref_id=request.source_ref_id,
            payload_sha256=payload_sha256,
            record_count=request.record_count,
            created_at_utc=now,
            lease_seconds=self._lease_seconds,
            correlation_id=request.correlation_id,
            request_payload_json=inline_req,
            outbound_payload_uri=outbound_uri,
            entry_id=delivery_id,
        )
        if draft_res.is_err:
            return Result.fail(draft_res.unwrap_err())

        claim_res = await self._ledger.claim_in_flight(draft_res.unwrap(), now_utc=now)
        if claim_res.is_err:
            return Result.fail(claim_res.unwrap_err())

        claim = claim_res.unwrap()
        entry = claim.entry

        if claim.outcome is DeliveryClaimOutcome.ALREADY_DELIVERED:
            logger.info(
                "delivery_ledger_idempotent_replay_hit",
                delivery_id=entry.id,
                idempotency_key=entry.idempotency_key,
                target_system=entry.target_system,
            )
            return Result.ok(
                DeliveryReceipt(
                    delivery_ledger_id=entry.id,
                    idempotency_key=entry.idempotency_key,
                    target_system=entry.target_system,
                    transport=entry.transport,
                    external_ack_id=entry.external_ack_id,
                    http_status_code=entry.http_status_code,
                    was_idempotent_replay=True,
                    outbound_payload_uri=entry.outbound_payload_uri,
                    delivered_at_utc=entry.delivered_at_utc,
                    response_payload_json=(
                        dict(entry.response_payload_json)
                        if entry.response_payload_json is not None
                        else None
                    ),
                )
            )

        if claim.outcome is DeliveryClaimOutcome.STALE_IN_FLIGHT_REQUIRES_RECONCILIATION:
            logger.error(
                "delivery_ledger_stale_inflight_reconciliation_required",
                delivery_id=entry.id,
                idempotency_key=entry.idempotency_key,
                target_system=entry.target_system,
                attempt_count=entry.attempt_count,
            )
            return Result.fail(
                ConflictError(
                    code="DELIVERY_STALE_IN_FLIGHT_RECONCILIATION_REQUIRED",
                    message=(
                        f"Outbound delivery '{entry.idempotency_key}' to '{entry.target_system}' "
                        f"has an expired IN_FLIGHT lease (delivery_id='{entry.id}')."
                    ),
                    remediation_hint=(
                        "Verify whether the external system received the prior attempt before "
                        "reconciling or issuing a new replay idempotency_key."
                    ),
                )
            )

        if not claim.is_claimed_for_execution:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_IN_FLIGHT",
                    message=(
                        f"Outbound delivery '{entry.idempotency_key}' to '{entry.target_system}' "
                        f"is currently {entry.status.value} with an active lease."
                    ),
                    remediation_hint="Wait for the active worker to finish before retrying.",
                )
            )

        # Phase 1 claim succeeded — commit before spilling or making external network calls.
        await self._commit_if_configured()

        effective_outbound_uri = entry.outbound_payload_uri
        if (
            needs_audit_spill
            and effective_outbound_uri is None
            and self._audit_storage is not None
            and spill_bytes is not None
        ):
            try:
                put_res = await self._audit_storage.put_partitioned(
                    layer=StorageLayer.AUDIT,
                    stream_name=f"outbound_{entry.target_system}",
                    batch_id=entry.id,
                    data=spill_bytes,
                    extension=spill_extension,
                    compression=CompressionCodec.ZSTD,
                    content_type=spill_content_type,
                    partition_date_utc=now,
                )
            except BaseException as exc:
                logger.error(
                    "delivery_ledger_audit_spill_interrupted",
                    delivery_id=entry.id,
                    target_system=entry.target_system,
                    error_type=type(exc).__name__,
                    error=scrub_string_value(str(exc)),
                )
                await self._mark_pre_send_retrying(
                    entry=entry,
                    error_code="AUDIT_SPILL_INTERRUPTED",
                    error_detail=f"{type(exc).__name__}: {exc}",
                )
                raise

            if put_res.is_err:
                spill_err = put_res.unwrap_err()
                logger.error(
                    "delivery_ledger_audit_spill_failed",
                    delivery_id=entry.id,
                    target_system=entry.target_system,
                    error_code=spill_err.code,
                )
                await self._mark_pre_send_retrying(
                    entry=entry,
                    error_code="AUDIT_SPILL_FAILED",
                    error_detail=spill_err.message,
                )
                return Result.fail(
                    TransientError(
                        code="AUDIT_SPILL_FAILED",
                        message=f"Failed to persist outbound audit payload: {spill_err.message}",
                        remediation_hint="Verify Object Storage availability before retrying outbound delivery.",
                    )
                )
            effective_outbound_uri = put_res.unwrap()

        # Post-claim external send: if cancelled or an unexpected exception escapes, the external
        # side-effect state is uncertain. Keep the row IN_FLIGHT so lease expiry triggers
        # STALE_IN_FLIGHT_REQUIRES_RECONCILIATION instead of blind auto-reclaim duplication.
        try:
            send_res = await send_fn()
        except asyncio.CancelledError:
            logger.error(
                "delivery_ledger_send_cancelled_reconciliation_required",
                delivery_id=entry.id,
                idempotency_key=entry.idempotency_key,
                target_system=entry.target_system,
            )
            raise
        except Exception as exc:
            logger.exception(
                "delivery_ledger_send_unexpected_exception_reconciliation_required",
                delivery_id=entry.id,
                idempotency_key=entry.idempotency_key,
                target_system=entry.target_system,
                error=scrub_string_value(str(exc)),
            )
            raise

        finish_now = max(datetime.now(UTC), entry.created_at_utc, entry.updated_at_utc)
        if send_res.is_err:
            failure = send_res.unwrap_err()
            scrubbed_err_resp = await self._prepare_response_payload(
                delivery_id=entry.id,
                target_system=entry.target_system,
                response_payload=failure.response_payload_json,
                now_utc=finish_now,
            )
            final_uri = failure.outbound_payload_uri or effective_outbound_uri
            scrubbed_detail = scrub_string_value(failure.error.message)
            if failure.is_retryable:
                transitioned_res = entry.mark_retrying(
                    error_code=failure.error.code,
                    error_detail=scrubbed_detail,
                    updated_at_utc=finish_now,
                    http_status_code=failure.http_status_code,
                    response_payload_json=scrubbed_err_resp,
                    outbound_payload_uri=final_uri,
                )
            else:
                transitioned_res = entry.mark_failed(
                    error_code=failure.error.code,
                    error_detail=scrubbed_detail,
                    failed_at_utc=finish_now,
                    http_status_code=failure.http_status_code,
                    response_payload_json=scrubbed_err_resp,
                    outbound_payload_uri=final_uri,
                )

            if transitioned_res.is_ok:
                upd_res = await self._ledger.update_final(transitioned_res.unwrap())
                if upd_res.is_err:
                    logger.error(
                        "delivery_ledger_finalize_failed",
                        delivery_id=entry.id,
                        target_system=entry.target_system,
                        error_code=upd_res.unwrap_err().code,
                    )
                else:
                    await self._commit_if_configured()
            else:
                logger.error(
                    "delivery_ledger_transition_failed",
                    delivery_id=entry.id,
                    error_code=transitioned_res.unwrap_err().code,
                )

            logger.error(
                "delivery_ledger_send_failed",
                delivery_id=entry.id,
                target_system=entry.target_system,
                error_code=failure.error.code,
                http_status_code=failure.http_status_code,
                is_retryable=failure.is_retryable,
            )
            return Result.fail(failure.error)

        outcome = send_res.unwrap()
        scrubbed_resp = await self._prepare_response_payload(
            delivery_id=entry.id,
            target_system=entry.target_system,
            response_payload=outcome.response_payload_json,
            now_utc=finish_now,
        )
        final_uri = outcome.outbound_payload_uri or effective_outbound_uri

        delivered_res = entry.mark_delivered(
            delivered_at_utc=finish_now,
            external_ack_id=outcome.external_ack_id,
            http_status_code=outcome.http_status_code,
            response_payload_json=scrubbed_resp,
            outbound_payload_uri=final_uri,
        )
        if delivered_res.is_err:
            err = delivered_res.unwrap_err()
            logger.error(
                "delivery_ledger_post_send_delivered_transition_failed",
                delivery_id=entry.id,
                idempotency_key=entry.idempotency_key,
                target_system=entry.target_system,
                external_ack_id=outcome.external_ack_id,
                http_status_code=outcome.http_status_code,
                error_code=err.code,
            )
            return Result.fail(err)

        final_res = await self._ledger.update_final(delivered_res.unwrap())
        if final_res.is_err:
            err = final_res.unwrap_err()
            logger.error(
                "delivery_ledger_post_send_delivered_persist_failed",
                delivery_id=entry.id,
                idempotency_key=entry.idempotency_key,
                target_system=entry.target_system,
                external_ack_id=outcome.external_ack_id,
                http_status_code=outcome.http_status_code,
                error_code=err.code,
            )
            return Result.fail(err)
        await self._commit_if_configured()

        persisted = final_res.unwrap()
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id=persisted.id,
                idempotency_key=persisted.idempotency_key,
                target_system=persisted.target_system,
                transport=persisted.transport,
                external_ack_id=persisted.external_ack_id,
                http_status_code=persisted.http_status_code,
                was_idempotent_replay=False,
                outbound_payload_uri=persisted.outbound_payload_uri,
                delivered_at_utc=persisted.delivered_at_utc,
                response_payload_json=(
                    dict(persisted.response_payload_json)
                    if persisted.response_payload_json is not None
                    else None
                ),
            )
        )
