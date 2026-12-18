"""Oracle Utilities MDM REST simulator: Silver batch receiver (Claim-Check + idempotency) & extraction trigger."""

from __future__ import annotations

import base64
import binascii
import hashlib
import re
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from urllib.parse import unquote, urlparse

import structlog
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from energy.entities.models import TargetSystem
from seedwork import DomainError, JsonDict, Result
from simulators.common.chaos import ChaosEngine, ChaosPolicy
from simulators.common.discovery_routes import (
    BoundedRingBuffer,
    attach_component_health_route,
)
from simulators.common.http_helpers import (
    IDEMPOTENCY_KEY_HEADER,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
    parse_json_object,
    parse_non_negative_int,
)
from simulators.common.operating_mode import (
    ComponentModeUpdate,
    ComponentStatusSnapshot,
    ComponentTickResult,
    HealthProfile,
    LoadProfile,
    UtilityComponentKind,
    resolve_default_profile,
    resolve_updated_profile,
)
from simulators.common.ports import ExtractionTriggerPort
from simulators.common.world import UtilityAssetRegistry
from storage import ClaimCheckMode
from storage.codecs import StorageCodec
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)

_ALLOWED_CLAIM_URI_SCHEMES: frozenset[str] = frozenset(
    {"", "memory", "s3", "gs", "az", "abfs", "file"}
)
_SHA256_HEX_RE = re.compile(r"\A[0-9a-f]{64}\Z")


@dataclass(frozen=True)
class MdmBatchReceiptRecord:
    """Recorded Oracle MDM Silver batch receipt."""

    ack_id: str
    idempotency_key: str
    batch_id: str
    delivery_mode: str
    record_count: int
    payload_sha256: str
    claim_check_uri: str | None
    claim_check_verified: bool = False


@dataclass(frozen=True)
class MdmCommandCallbackRecord:
    """Recorded UC-02 remote command callback received by the Oracle MDM simulator."""

    ack_id: str
    idempotency_key: str
    event_kind: str
    batch_id: str
    external_batch_id: str
    status: str
    command_count: int
    correlation_id: str
    payload: JsonDict
    received_at_utc: datetime


@dataclass
class OracleMdmSimulatorState:
    """Inspectable per-instance state for Oracle MDM simulator."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    mdm_batches: BoundedRingBuffer[MdmBatchReceiptRecord] = field(default_factory=BoundedRingBuffer)
    recorded_command_callbacks: BoundedRingBuffer[MdmCommandCallbackRecord] = field(
        default_factory=BoundedRingBuffer
    )

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


def _validate_claim_check_uri(uri: str) -> Result[str, JSONResponse]:
    cleaned = uri.strip()
    if not cleaned or "\x00" in cleaned or "\\" in cleaned:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "claimCheckUri contains forbidden characters.",
                },
            )
        )
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() not in _ALLOWED_CLAIM_URI_SCHEMES:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": f"Unsupported claimCheckUri scheme '{parsed.scheme}'.",
                },
            )
        )
    decoded_path = unquote(parsed.path)
    if "\x00" in decoded_path or "\\" in decoded_path:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "Decoded claimCheckUri contains forbidden characters.",
                },
            )
        )
    if not parsed.scheme and decoded_path.startswith("/"):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "Relative claimCheckUri must not start with '/'.",
                },
            )
        )
    segments = [seg for seg in decoded_path.split("/") if seg]
    if not segments or any(seg in (".", "..") for seg in segments):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "PATH_TRAVERSAL_BLOCKED",
                    "message": "claimCheckUri contains forbidden path traversal segments.",
                },
            )
        )
    return Result.ok(cleaned)


async def _verify_claim_check_object(
    *,
    storage: ObjectStoragePort,
    claim_check_uri: str,
    expected_sha256: str,
) -> Result[None, JSONResponse]:
    uri_res = _validate_claim_check_uri(claim_check_uri)
    if uri_res.is_err:
        return Result.fail(uri_res.unwrap_err())
    valid_uri = uri_res.unwrap()
    if not _SHA256_HEX_RE.fullmatch(expected_sha256):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_PAYLOAD_SHA256",
                    "message": "OBJECT_STORAGE_CLAIM_CHECK requires a valid 64-char hex payloadSha256.",
                },
            )
        )
    read_res = await storage.get_bytes(valid_uri)
    if read_res.is_err:
        err = read_res.unwrap_err()
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "MDM_CLAIM_CHECK_VERIFICATION_FAILED",
                    "message": f"Failed to read claimCheckUri '{claim_check_uri}': {err.message}",
                },
            )
        )
    codec = StorageCodec.detect_from_uri(urlparse(valid_uri).path)
    decomp_res = StorageCodec.decompress(read_res.unwrap(), codec)
    if decomp_res.is_err:
        err = decomp_res.unwrap_err()
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "MDM_CLAIM_CHECK_VERIFICATION_FAILED",
                    "message": f"Failed to decompress claimCheckUri '{claim_check_uri}': {err.message}",
                },
            )
        )
    actual_sha = hashlib.sha256(decomp_res.unwrap()).hexdigest()
    if actual_sha != expected_sha256:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "MDM_CLAIM_CHECK_VERIFICATION_FAILED",
                    "message": "Decompressed claim-check payload SHA-256 does not match payloadSha256.",
                    "expected": expected_sha256,
                    "actual": actual_sha,
                },
            )
        )
    return Result.ok(None)


def create_oracle_mdm_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
    claim_storage: ObjectStoragePort | None = None,
) -> tuple[FastAPI, OracleMdmSimulatorState]:
    """Build a standalone FastAPI ASGI simulator for Oracle Utilities MDM REST batch delivery."""
    state = OracleMdmSimulatorState(chaos=ChaosEngine(chaos_policy))
    app = FastAPI(title="Integrena Oracle MDM Simulator")
    attach_component_health_route(app, component_id="mdm_oracle", chaos=state.chaos)

    @app.post("/mdm/v1/batches")
    async def receive_mdm_batch(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label=TargetSystem.ORACLE_MDM.value.upper(),
        )
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        count_res = parse_non_negative_int(
            body.get("recordCount"),
            field_name="recordCount",
            default=0,
        )
        if count_res.is_err:
            return count_res.unwrap_err()

        raw_mode = body.get("deliveryMode", ClaimCheckMode.INLINE.value)
        if not isinstance(raw_mode, str) or raw_mode not in (
            ClaimCheckMode.INLINE.value,
            ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK.value,
        ):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_DELIVERY_MODE",
                    "message": f"Unsupported deliveryMode: {raw_mode!r}.",
                },
            )
        delivery_mode = raw_mode

        raw_batch_id = body.get("batchId")
        if raw_batch_id is not None and not isinstance(raw_batch_id, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_BATCH_ID",
                    "message": "Field 'batchId' must be a string.",
                },
            )
        batch_id = raw_batch_id.strip() if isinstance(raw_batch_id, str) else ""

        raw_sha = body.get("payloadSha256")
        if raw_sha is not None and not isinstance(raw_sha, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_PAYLOAD_SHA256",
                    "message": "Field 'payloadSha256' must be a string.",
                },
            )
        expected_sha = raw_sha.strip().lower() if isinstance(raw_sha, str) else ""

        claim_uri_raw = body.get("claimCheckUri")
        if claim_uri_raw is not None and not isinstance(claim_uri_raw, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "Field 'claimCheckUri' must be a string.",
                },
            )
        claim_uri = (
            claim_uri_raw.strip()
            if isinstance(claim_uri_raw, str) and claim_uri_raw.strip()
            else None
        )
        claim_verified = False

        if delivery_mode == ClaimCheckMode.INLINE.value and "payloadText" in body:
            raw_text = body["payloadText"]
            if not isinstance(raw_text, str):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_PAYLOAD_TEXT",
                        "message": "Field 'payloadText' must be a string.",
                    },
                )
            raw_enc = body.get("payloadEncoding", "utf-8")
            encoding = raw_enc.strip().lower() if isinstance(raw_enc, str) else ""
            if encoding not in ("utf-8", "base64"):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_INLINE_PAYLOAD_ENCODING",
                        "message": f"Unsupported payloadEncoding: {raw_enc!r}.",
                    },
                )
            try:
                decoded_bytes = (
                    base64.b64decode(raw_text.encode("ascii"), validate=True)
                    if encoding == "base64"
                    else raw_text.encode("utf-8")
                )
            except (binascii.Error, UnicodeEncodeError, ValueError):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_INLINE_PAYLOAD_ENCODING",
                        "message": "Invalid base64 payloadText.",
                    },
                )
            actual_sha = hashlib.sha256(decoded_bytes).hexdigest()
            if expected_sha and actual_sha != expected_sha:
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "MDM_SHA256_MISMATCH",
                        "expected": expected_sha,
                        "actual": actual_sha,
                    },
                )
        elif delivery_mode == ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK.value:
            if claim_uri is None:
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "MDM_MISSING_CLAIM_CHECK_URI",
                        "message": "OBJECT_STORAGE_CLAIM_CHECK delivery requires a non-empty claimCheckUri.",
                    },
                )
            uri_check = _validate_claim_check_uri(claim_uri)
            if uri_check.is_err:
                return uri_check.unwrap_err()
            if claim_storage is not None:
                verify_res = await _verify_claim_check_object(
                    storage=claim_storage,
                    claim_check_uri=claim_uri,
                    expected_sha256=expected_sha,
                )
                if verify_res.is_err:
                    return verify_res.unwrap_err()
                claim_verified = True

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="mdm-ack",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=200,
                content={"ackId": reservation.ack_id, "duplicate": True},
            )

        try:
            record = MdmBatchReceiptRecord(
                ack_id=reservation.ack_id,
                idempotency_key=idempotency_key,
                batch_id=batch_id,
                delivery_mode=delivery_mode,
                record_count=count_res.unwrap(),
                payload_sha256=expected_sha,
                claim_check_uri=claim_uri,
                claim_check_verified=claim_verified,
            )
            state.mdm_batches.append(record)
            await state.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
        except BaseException:
            await state.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
            raise

        logger.info(
            "mdm_oracle_sim_batch_received",
            ack_id=reservation.ack_id,
            batch_id=record.batch_id,
            delivery_mode=delivery_mode,
            record_count=record.record_count,
            claim_check_verified=claim_verified,
        )
        return JSONResponse(
            status_code=202,
            content={"ackId": reservation.ack_id, "status": "ACCEPTED"},
        )

    @app.post("/command-callbacks")
    async def receive_command_callback(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
        x_correlation_id: str = Header(default="", alias="X-Correlation-Id"),
    ) -> Response:
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label=TargetSystem.ORACLE_MDM.value.upper(),
        )
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        raw_event_kind = body.get("event_kind")
        if not isinstance(raw_event_kind, str) or not raw_event_kind.strip():
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_EVENT_KIND",
                    "message": "Field 'event_kind' is required.",
                },
            )
        event_kind = raw_event_kind.strip()
        for field_name in ("batch_id", "external_batch_id", "status", "correlation_id"):
            field_val = body.get(field_name)
            if field_val is not None and not isinstance(field_val, str):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_CALLBACK_FIELD",
                        "message": f"Field '{field_name}' must be a string when provided.",
                    },
                )
        raw_commands = body.get("commands")
        if raw_commands is not None and not isinstance(raw_commands, list):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CALLBACK_FIELD",
                    "message": "Field 'commands' must be a list when provided.",
                },
            )
        raw_batch_id = body.get("batch_id")
        batch_id = raw_batch_id.strip() if isinstance(raw_batch_id, str) else ""
        raw_ext_batch = body.get("external_batch_id")
        external_batch_id = raw_ext_batch.strip() if isinstance(raw_ext_batch, str) else ""
        raw_status = body.get("status")
        status_str = raw_status.strip() if isinstance(raw_status, str) else ""
        command_count = len(raw_commands) if isinstance(raw_commands, list) else 0
        raw_corr = body.get("correlation_id")
        corr_id = (
            raw_corr.strip()
            if isinstance(raw_corr, str) and raw_corr.strip()
            else x_correlation_id.strip()
        )

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="mdm-cb",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=200,
                content={
                    "ackId": reservation.ack_id,
                    "status": "RECEIVED",
                    "event_kind": event_kind,
                    "duplicate": True,
                },
            )

        try:
            state.recorded_command_callbacks.append(
                MdmCommandCallbackRecord(
                    ack_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    event_kind=event_kind,
                    batch_id=batch_id,
                    external_batch_id=external_batch_id,
                    status=status_str,
                    command_count=command_count,
                    correlation_id=corr_id,
                    payload=body,
                    received_at_utc=datetime.now(UTC),
                )
            )
            await state.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
        except BaseException:
            await state.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
            raise

        logger.info(
            "mdm_oracle_sim_command_callback_received",
            ack_id=reservation.ack_id,
            batch_id=batch_id,
            event_kind=event_kind,
            command_count=command_count,
        )
        return JSONResponse(
            status_code=200,
            content={
                "ackId": reservation.ack_id,
                "status": "RECEIVED",
                "event_kind": event_kind,
            },
        )

    @app.get("/sim/command-callbacks")
    async def list_command_callbacks() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "count": state.recorded_command_callbacks.total_count,
                "callbacks": [
                    {
                        "ack_id": rec.ack_id,
                        "event_kind": rec.event_kind,
                        "batch_id": rec.batch_id,
                        "external_batch_id": rec.external_batch_id,
                        "status": rec.status,
                        "command_count": rec.command_count,
                        "correlation_id": rec.correlation_id,
                        "received_at_utc": rec.received_at_utc.isoformat(),
                    }
                    for rec in state.recorded_command_callbacks.snapshot()
                ],
            },
        )

    @app.get("/sim/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "component": "mdm_oracle",
                "batches": state.mdm_batches.total_count,
                "command_callbacks": state.recorded_command_callbacks.total_count,
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    return app, state


class OracleMdmComponent:
    """Independent Oracle MDM utility app simulator implementing UtilitySimulatorComponentPort."""

    def __init__(
        self,
        *,
        registry: UtilityAssetRegistry,
        claim_storage: ObjectStoragePort | None = None,
        extraction_trigger: ExtractionTriggerPort | None = None,
        initial_load: LoadProfile = LoadProfile.NORMAL,
        initial_health: HealthProfile = HealthProfile.HEALTHY,
        seed: int = 401,
    ) -> None:
        self._registry = registry
        self._extraction_trigger = extraction_trigger
        self._initial_load = initial_load
        self._initial_health = initial_health
        self._seed = seed
        self._lock = threading.Lock()
        self._profile = resolve_default_profile(
            UtilityComponentKind.MDM,
            initial_load,
            initial_health,
            seed=seed,
        )
        self._emitted_total = 0
        self._emit_errors = 0
        self._tick_seq = 0
        self._last_tick_at_utc: datetime | None = None

        app, state = create_oracle_mdm_simulator_app(
            chaos_policy=self._profile.chaos_policy,
            claim_storage=claim_storage,
        )
        self._app = app
        self._state = state

    @property
    def component_id(self) -> str:
        return "mdm_oracle"

    @property
    def kind(self) -> UtilityComponentKind:
        return UtilityComponentKind.MDM

    @property
    def mount_path(self) -> str:
        return "/mdm/oracle"

    @property
    def app(self) -> FastAPI:
        return self._app

    @property
    def state(self) -> OracleMdmSimulatorState:
        return self._state

    def get_status(self) -> ComponentStatusSnapshot:
        with self._lock:
            profile = self._profile
            emitted = self._emitted_total
            emit_errors = self._emit_errors
            last_tick = self._last_tick_at_utc
        return ComponentStatusSnapshot(
            component_id=self.component_id,
            kind=self.kind,
            mount_path=self.mount_path,
            load_profile=profile.load_profile,
            health_profile=profile.health_profile,
            events_per_minute=profile.events_per_minute,
            batch_size=profile.batch_size,
            page_size=profile.page_size,
            emitted_total=emitted,
            received_total=(
                self._state.mdm_batches.total_count
                + self._state.recorded_command_callbacks.total_count
            ),
            duplicate_attempts=self._state.duplicate_delivery_attempts,
            fault_counts=self._state.chaos.snapshot_counts(),
            emit_errors=emit_errors,
            last_tick_at_utc=last_tick,
            mdm_batches_received=self._state.mdm_batches.total_count,
        )

    def configure(
        self,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        with self._lock:
            upd_res = resolve_updated_profile(
                UtilityComponentKind.MDM,
                self._profile,
                update,
                seed=self._seed,
            )
            if upd_res.is_err:
                return Result.fail(upd_res.unwrap_err())
            new_profile, chaos_changed = upd_res.unwrap()
            self._profile = new_profile
            if chaos_changed:
                self._state.chaos.reset(new_profile.chaos_policy)
        return Result.ok(self.get_status())

    async def emit_tick(
        self,
        *,
        now_utc: datetime,
    ) -> Result[ComponentTickResult, DomainError]:
        ts = now_utc.astimezone(UTC)
        with self._lock:
            profile = self._profile
            if profile.load_profile is LoadProfile.PAUSED:
                self._last_tick_at_utc = ts
                return Result.ok(
                    ComponentTickResult(
                        component_id=self.component_id,
                        kind=self.kind,
                        load_profile=profile.load_profile,
                        health_profile=profile.health_profile,
                        emitted_count=0,
                        ticked_at_utc=ts,
                    )
                )
            self._tick_seq += 1
            tick_seq = self._tick_seq

        errors: list[str] = []
        emitted_count = 0
        if self._extraction_trigger is not None:
            serials = self._registry.all_meter_serials()[: profile.batch_size]
            if serials:
                trig_res = await self._extraction_trigger.trigger_extraction(
                    meter_serials=serials,
                    start_utc=ts - timedelta(hours=1),
                    end_utc=ts,
                    correlation_id=f"mdm-oracle-extract-{tick_seq:06d}",
                )
                if trig_res.is_err:
                    err = trig_res.unwrap_err()
                    errors.append(f"extract_trigger:{err.code}:{err.message}")
                    logger.error(
                        "mdm_oracle_sim_trigger_failed",
                        component_id=self.component_id,
                        error_code=err.code,
                    )
                else:
                    emitted_count = 1

        with self._lock:
            self._emitted_total += emitted_count
            self._emit_errors += len(errors)
            self._last_tick_at_utc = ts

        return Result.ok(
            ComponentTickResult(
                component_id=self.component_id,
                kind=self.kind,
                load_profile=profile.load_profile,
                health_profile=profile.health_profile,
                emitted_count=emitted_count,
                errors=tuple(errors),
                ticked_at_utc=ts,
            )
        )

    def reset(self) -> None:
        with self._lock:
            self._profile = resolve_default_profile(
                UtilityComponentKind.MDM,
                self._initial_load,
                self._initial_health,
                seed=self._seed,
            )
            self._state.chaos.reset(self._profile.chaos_policy)
            self._state.idempotency.reset()
            self._state.mdm_batches.clear()
            self._state.recorded_command_callbacks.clear()
            self._emitted_total = 0
            self._emit_errors = 0
            self._tick_seq = 0
            self._last_tick_at_utc = None
