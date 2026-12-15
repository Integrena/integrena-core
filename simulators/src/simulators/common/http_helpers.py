"""Shared DRY HTTP helpers, LRU-bounded single-flight IdempotencyTracker, and strict input parsers."""

from __future__ import annotations

import asyncio
import json
import re
import threading
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

from fastapi import Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response

from seedwork import JsonDict, Result
from simulators.common.chaos import ChaosEngine, FaultMode

IDEMPOTENCY_KEY_HEADER = "Idempotency-Key"
DEFAULT_MAX_JSON_REQUEST_BYTES = 16 * 1024 * 1024  # 16 MiB
DEFAULT_MAX_IDEMPOTENCY_KEYS = 50_000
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
    generation: int = 0


@dataclass
class _InFlightEntry:
    ack_id: str
    generation: int
    loop: asyncio.AbstractEventLoop
    done: asyncio.Event


class IdempotencyTracker:
    """Thread- & concurrency-safe LRU-bounded single-flight idempotency tracker with generation fencing.

    Bounded to ``max_entries`` committed keys (evicting oldest entries via LRU ``OrderedDict``)
    so long-running soak tests maintain strictly $O(1)$ memory while tracking exact duplicates.
    A monotonic ``_generation`` counter incremented on ``reset()`` prevents ABA ``ack_id``
    collisions from stale pre-reset in-flight requests, and ``threading.Lock`` +
    ``loop.call_soon_threadsafe`` keeps cross-thread ``reset()`` safe.
    """

    def __init__(self, *, max_entries: int = DEFAULT_MAX_IDEMPOTENCY_KEYS) -> None:
        if isinstance(max_entries, bool) or max_entries < 1:
            raise ValueError(f"max_entries must be >= 1, got {max_entries!r}")
        self._max_entries = max_entries
        self._lock = threading.Lock()
        self._seen: OrderedDict[str, str] = OrderedDict()
        self._in_flight: dict[str, _InFlightEntry] = {}
        self._counters: dict[str, int] = {}
        self._duplicate_attempts = 0
        self._generation = 0

    @property
    def duplicate_attempts(self) -> int:
        with self._lock:
            return self._duplicate_attempts

    @property
    def committed_count(self) -> int:
        with self._lock:
            return len(self._seen)

    @property
    def seen_keys(self) -> dict[str, str]:
        with self._lock:
            return dict(self._seen)

    def _record_seen_lru(self, clean_key: str, ack_id: str) -> None:
        self._seen[clean_key] = ack_id
        self._seen.move_to_end(clean_key)
        while len(self._seen) > self._max_entries:
            self._seen.popitem(last=False)

    async def reserve(self, *, idempotency_key: str, prefix: str) -> IdempotencyReservation:
        """Await any in-flight owner, return committed duplicate, or claim a new ack_id."""
        clean_key = idempotency_key.strip()
        running_loop = asyncio.get_running_loop()
        while True:
            wait_event: asyncio.Event | None = None
            with self._lock:
                gen = self._generation
                if clean_key:
                    if clean_key in self._seen:
                        self._seen.move_to_end(clean_key)
                        self._duplicate_attempts += 1
                        return IdempotencyReservation(
                            ack_id=self._seen[clean_key],
                            is_duplicate=True,
                            generation=gen,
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
                            generation=gen,
                            loop=running_loop,
                            done=asyncio.Event(),
                        )
                        return IdempotencyReservation(
                            ack_id=ack_id,
                            is_duplicate=False,
                            generation=gen,
                        )
                else:
                    next_seq = self._counters.get(prefix, 0) + 1
                    self._counters[prefix] = next_seq
                    return IdempotencyReservation(
                        ack_id=f"{prefix}-{next_seq:06d}",
                        is_duplicate=False,
                        generation=gen,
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
        running_loop = asyncio.get_running_loop()
        while True:
            wait_event: asyncio.Event | None = None
            with self._lock:
                gen = self._generation
                if clean_key:
                    if clean_key in self._seen:
                        self._seen.move_to_end(clean_key)
                        self._duplicate_attempts += 1
                        return IdempotencyReservation(
                            ack_id=self._seen[clean_key],
                            is_duplicate=True,
                            generation=gen,
                        )
                    in_flight = self._in_flight.get(clean_key)
                    if in_flight is not None:
                        wait_event = in_flight.done
                    else:
                        self._in_flight[clean_key] = _InFlightEntry(
                            ack_id=value,
                            generation=gen,
                            loop=running_loop,
                            done=asyncio.Event(),
                        )
                        return IdempotencyReservation(
                            ack_id=value,
                            is_duplicate=False,
                            generation=gen,
                        )
                else:
                    return IdempotencyReservation(
                        ack_id=value,
                        is_duplicate=False,
                        generation=gen,
                    )
            await wait_event.wait()

    async def commit(
        self,
        *,
        idempotency_key: str,
        ack_id: str,
        generation: int | None = None,
    ) -> None:
        """Promote an owned in-flight reservation to committed and wake any waiting callers."""
        clean_key = idempotency_key.strip()
        if not clean_key:
            return
        entry_to_wake: _InFlightEntry | None = None
        with self._lock:
            entry = self._in_flight.get(clean_key)
            if (
                entry is not None
                and entry.ack_id == ack_id
                and (generation is None or entry.generation == generation)
            ):
                self._in_flight.pop(clean_key)
                self._record_seen_lru(clean_key, ack_id)
                entry_to_wake = entry
        if entry_to_wake is not None:
            _wake_in_flight_entry(entry_to_wake)

    async def release_on_failure(
        self,
        *,
        idempotency_key: str,
        ack_id: str | None = None,
        generation: int | None = None,
    ) -> None:
        """Abort an owned in-flight reservation on failure and wake waiting callers to retry."""
        clean_key = idempotency_key.strip()
        if not clean_key:
            return
        entry_to_wake: _InFlightEntry | None = None
        with self._lock:
            entry = self._in_flight.get(clean_key)
            if (
                entry is not None
                and (ack_id is None or entry.ack_id == ack_id)
                and (generation is None or entry.generation == generation)
            ):
                self._in_flight.pop(clean_key)
                entry_to_wake = entry
        if entry_to_wake is not None:
            _wake_in_flight_entry(entry_to_wake)

    def reset(self) -> None:
        """Thread-safely increment generation, clear state, and wake any in-flight waiters."""
        with self._lock:
            self._generation += 1
            in_flight_entries = list(self._in_flight.values())
            self._in_flight.clear()
            self._seen.clear()
            self._counters.clear()
            self._duplicate_attempts = 0
        for entry in in_flight_entries:
            _wake_in_flight_entry(entry)


def _wake_in_flight_entry(entry: _InFlightEntry) -> None:
    if entry.loop.is_closed():
        return
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if running is entry.loop:
        entry.done.set()
    else:
        entry.loop.call_soon_threadsafe(entry.done.set)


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


def parse_optional_str(
    raw: object,
    *,
    field_name: str,
    default: str = "",
    extra_error_fields: Mapping[str, object] | None = None,
) -> Result[str, JSONResponse]:
    """Strictly parse an optional string field, returning HTTP 400 on non-string values."""
    if raw is None:
        return Result.ok(default)
    if not isinstance(raw, str):
        extra = dict(extra_error_fields) if extra_error_fields is not None else {}
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    **extra,
                    "error": f"INVALID_{field_name.upper()}",
                    "message": f"Field '{field_name}' must be a string.",
                },
            )
        )
    return Result.ok(raw.strip())


def parse_optional_str_list(
    raw: object,
    *,
    field_name: str,
    extra_error_fields: Mapping[str, object] | None = None,
) -> Result[tuple[str, ...], JSONResponse]:
    """Strictly parse an optional list of non-empty strings, returning HTTP 400 on bad types."""
    if raw is None:
        return Result.ok(())
    if not isinstance(raw, list) or any(
        not isinstance(item, str) or not item.strip() for item in raw
    ):
        extra = dict(extra_error_fields) if extra_error_fields is not None else {}
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    **extra,
                    "error": f"INVALID_{field_name.upper()}",
                    "message": f"Field '{field_name}' must be a list of non-empty strings.",
                },
            )
        )
    return Result.ok(tuple(item.strip() for item in raw))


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
    extra_error_fields: Mapping[str, object] | None = None,
) -> Result[datetime, JSONResponse]:
    """Strictly parse a timezone-aware ISO-8601 timestamp into UTC, returning HTTP 400 on failure."""
    if raw is None and default is not None:
        return Result.ok(default.astimezone(UTC))
    extra = dict(extra_error_fields) if extra_error_fields is not None else {}
    if not isinstance(raw, str) or not raw.strip():
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    **extra,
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
                    **extra,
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
                    **extra,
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
