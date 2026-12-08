"""Shared DRY HTTP helpers, single-flight IdempotencyTracker, and strict input parsers."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

from fastapi import Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response

from canonical import JsonDict, Result
from simulators.common.chaos import ChaosEngine, FaultMode

IDEMPOTENCY_KEY_HEADER = "Idempotency-Key"
DEFAULT_MAX_JSON_REQUEST_BYTES = 16 * 1024 * 1024  # 16 MiB
_SAFE_KEY_SEGMENT_RE = re.compile(r"\A[A-Za-z0-9._-]{1,128}\Z")


def validate_safe_key_segment(value: str, *, field_name: str) -> Result[str, str]:
    """Validate a single flat object-storage key segment against CWE-22 path traversal."""
    cleaned = value.strip()
    if (
        not cleaned
        or cleaned in (".", "..")
        or "\x00" in cleaned
        or "/" in cleaned
        or "\\" in cleaned
        or _SAFE_KEY_SEGMENT_RE.fullmatch(cleaned) is None
    ):
        return Result.fail(f"Field '{field_name}' contains invalid or path-traversal characters.")
    return Result.ok(cleaned)


def validate_bronze_prefix(bronze_prefix: str) -> str:
    """Validate a slash-delimited Bronze key prefix against CWE-22 traversal at startup."""
    cleaned = bronze_prefix.strip().strip("/")
    if not cleaned or "\x00" in cleaned or "\\" in cleaned:
        raise ValueError(f"Invalid bronze_prefix: {bronze_prefix!r}")
    for seg in cleaned.split("/"):
        seg_res = validate_safe_key_segment(seg, field_name="bronze_prefix")
        if seg_res.is_err:
            raise ValueError(f"Unsafe segment {seg!r} in bronze_prefix: {bronze_prefix!r}")
    return cleaned


@dataclass(frozen=True)
class IdempotencyReservation:
    """Result of atomically checking/reserving an Idempotency-Key inside ``IdempotencyTracker``."""

    ack_id: str
    is_duplicate: bool


@dataclass
class _InFlightEntry:
    ack_id: str
    done: asyncio.Event


class IdempotencyTracker:
    """Concurrency-safe single-flight idempotency tracker with commit/rollback semantics.

    Concurrent requests arriving with the same ``Idempotency-Key`` while the first owner is
    still executing async side effects (e.g., Bronze object writes) wait on the owner's
    ``asyncio.Event`` rather than receiving a phantom ``202 ACCEPTED`` for an uncommitted write.
    Callers MUST invoke ``await commit(...)`` on success and ``await release_on_failure(...)``
    in ``except``/error branches so waiting callers are always unblocked cleanly.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._seen: dict[str, str] = {}
        self._in_flight: dict[str, _InFlightEntry] = {}
        self._counters: dict[str, int] = {}
        self._duplicate_attempts = 0

    @property
    def duplicate_attempts(self) -> int:
        return self._duplicate_attempts

    @property
    def seen_keys(self) -> dict[str, str]:
        return dict(self._seen)

    async def reserve(self, *, idempotency_key: str, prefix: str) -> IdempotencyReservation:
        """Await any in-flight owner, return committed duplicate, or claim a new ack_id."""
        clean_key = idempotency_key.strip()
        while True:
            wait_event: asyncio.Event | None = None
            async with self._lock:
                if clean_key:
                    if clean_key in self._seen:
                        self._duplicate_attempts += 1
                        return IdempotencyReservation(
                            ack_id=self._seen[clean_key],
                            is_duplicate=True,
                        )
                    in_flight = self._in_flight.get(clean_key)
                    if in_flight is not None:
                        wait_event = in_flight.done
                    else:
                        next_seq = self._counters.get(prefix, 0) + 1
                        self._counters[prefix] = next_seq
                        ack_id = f"{prefix}-{next_seq:06d}"
                        self._in_flight[clean_key] = _InFlightEntry(
                            ack_id=ack_id,
                            done=asyncio.Event(),
                        )
                        return IdempotencyReservation(ack_id=ack_id, is_duplicate=False)
                else:
                    next_seq = self._counters.get(prefix, 0) + 1
                    self._counters[prefix] = next_seq
                    return IdempotencyReservation(
                        ack_id=f"{prefix}-{next_seq:06d}",
                        is_duplicate=False,
                    )
            await wait_event.wait()

    async def reserve_existing_value(
        self,
        *,
        idempotency_key: str,
        value: str,
    ) -> IdempotencyReservation:
        """Atomically record a caller-supplied entity ID (e.g. SAP PATCH key) under single-flight control."""
        clean_key = idempotency_key.strip()
        while True:
            wait_event: asyncio.Event | None = None
            async with self._lock:
                if clean_key:
                    if clean_key in self._seen:
                        self._duplicate_attempts += 1
                        return IdempotencyReservation(
                            ack_id=self._seen[clean_key],
                            is_duplicate=True,
                        )
                    in_flight = self._in_flight.get(clean_key)
                    if in_flight is not None:
                        wait_event = in_flight.done
                    else:
                        self._in_flight[clean_key] = _InFlightEntry(
                            ack_id=value,
                            done=asyncio.Event(),
                        )
                        return IdempotencyReservation(ack_id=value, is_duplicate=False)
                else:
                    return IdempotencyReservation(ack_id=value, is_duplicate=False)
            await wait_event.wait()

    async def commit(self, *, idempotency_key: str, ack_id: str) -> None:
        """Promote an owned in-flight reservation to committed and wake any waiting callers."""
        clean_key = idempotency_key.strip()
        if not clean_key:
            return
        async with self._lock:
            entry = self._in_flight.get(clean_key)
            if entry is not None and entry.ack_id == ack_id:
                self._in_flight.pop(clean_key)
                self._seen[clean_key] = ack_id
                entry.done.set()

    async def release_on_failure(
        self,
        *,
        idempotency_key: str,
        ack_id: str | None = None,
    ) -> None:
        """Abort an owned in-flight reservation on failure and wake waiting callers to retry."""
        clean_key = idempotency_key.strip()
        if not clean_key:
            return
        async with self._lock:
            entry = self._in_flight.get(clean_key)
            if entry is not None and (ack_id is None or entry.ack_id == ack_id):
                self._in_flight.pop(clean_key)
                entry.done.set()


def evaluate_rest_chaos_response(
    engine: ChaosEngine,
    *,
    vendor_label: str,
    extra_error_fields: Mapping[str, object] | None = None,
) -> Response | None:
    """Evaluate ``ChaosEngine`` and construct a standardized HTTP 429/503/422/malformed response."""
    decision = engine.evaluate()
    if decision.mode is FaultMode.ALLOW:
        return None
    extra = dict(extra_error_fields) if extra_error_fields is not None else {}
    if decision.mode in (FaultMode.RATE_LIMIT_429, FaultMode.UNAVAILABLE_503):
        headers = (
            {"Retry-After": str(decision.retry_after_seconds)}
            if decision.retry_after_seconds is not None
            else {}
        )
        body: dict[str, object] = {
            **extra,
            "error": decision.mode.value,
            "target": vendor_label,
            "message": decision.reason,
        }
        return JSONResponse(status_code=decision.http_status, content=body, headers=headers)
    if decision.mode is FaultMode.MALFORMED_BODY:
        return PlainTextResponse(
            status_code=200,
            content=f"{{malformed-{vendor_label.lower()}-json",
        )
    err_body: dict[str, object] = {
        **extra,
        "error": f"{vendor_label}_VENDOR_ERROR",
        "message": decision.reason,
    }
    return JSONResponse(status_code=422, content=err_body)


async def parse_json_object(
    request: Request,
    *,
    max_bytes: int = DEFAULT_MAX_JSON_REQUEST_BYTES,
) -> Result[JsonDict, JSONResponse]:
    """Safely parse a bounded HTTP request body as a JSON object (413 oversize, 400 malformed)."""
    raw_bytes = await request.body()
    if len(raw_bytes) > max_bytes:
        return Result.fail(
            JSONResponse(
                status_code=413,
                content={
                    "error": "PAYLOAD_TOO_LARGE",
                    "message": f"Request body exceeds max_bytes ({max_bytes}).",
                },
            )
        )
    try:
        decoded: object = json.loads(raw_bytes.decode("utf-8"))
    except (json.JSONDecodeError, ValueError, UnicodeDecodeError, RecursionError):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_JSON",
                    "message": "Request body must be valid UTF-8 JSON.",
                },
            )
        )
    if not isinstance(decoded, dict):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_JSON_OBJECT",
                    "message": "Request JSON root must be an object.",
                },
            )
        )
    return Result.ok(decoded)


def parse_iso_utc(
    raw: object,
    *,
    field_name: str,
    default: datetime | None = None,
) -> Result[datetime, JSONResponse]:
    """Strictly parse a timezone-aware ISO-8601 timestamp into UTC, returning HTTP 400 on failure."""
    if raw is None and default is not None:
        return Result.ok(default.astimezone(UTC))
    if not isinstance(raw, str) or not raw.strip():
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_TIMESTAMP",
                    "message": f"Field '{field_name}' must be a non-empty ISO-8601 timestamp string.",
                },
            )
        )
    try:
        parsed = datetime.fromisoformat(raw.strip())
    except ValueError:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_TIMESTAMP",
                    "message": f"Field '{field_name}' is not a valid ISO-8601 timestamp.",
                },
            )
        )
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "NAIVE_TIMESTAMP",
                    "message": f"Field '{field_name}' must include an explicit UTC timezone offset.",
                },
            )
        )
    return Result.ok(parsed.astimezone(UTC))


def parse_non_negative_int(
    raw: object,
    *,
    field_name: str,
    default: int | None = None,
) -> Result[int, JSONResponse]:
    """Strictly parse a non-negative integer (rejecting booleans, floats, and strings)."""
    if raw is None and default is not None:
        return Result.ok(default)
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_INTEGER",
                    "message": f"Field '{field_name}' must be a non-negative integer.",
                },
            )
        )
    return Result.ok(raw)
