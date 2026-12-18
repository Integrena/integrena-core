"""Single-tenant lock-safe Micro-Batch Coalescer releasing locks across network flush I/O."""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Iterable

import structlog

from energy.entities.models import EnergyIdPrefix
from energy.logic.vee.ports.storage import (
    BatchFlusherPort,
    CoalescerMetrics,
)
from seedwork import generate_id

logger = structlog.get_logger(__name__)


class MicroBatchCoalescer[T]:
    """Async-safe sliding-window buffer coalescing high-frequency items into Bronze micro-batches.

    Never holds ``self._lock`` across network flush I/O so concurrent producers never stall.
    Restores all un-flushed chunks and the original window start timestamp on any failure or
    task cancellation (``BaseException`` including ``asyncio.CancelledError``).
    """

    def __init__(
        self,
        *,
        stream_name: str,
        flusher: BatchFlusherPort[T],
        batch_size_threshold: int = 25_000,
        max_window_seconds: float = 60.0,
    ) -> None:
        if batch_size_threshold <= 0:
            raise ValueError("batch_size_threshold must be > 0")
        if not math.isfinite(max_window_seconds) or max_window_seconds <= 0.0:
            raise ValueError("max_window_seconds must be finite and > 0.0")
        self._stream_name = stream_name
        self._flusher = flusher
        self._batch_size_threshold = batch_size_threshold
        self._max_window_seconds = max_window_seconds
        self._buffer: list[T] = []
        self._window_start_time: float = time.monotonic()
        self._lock = asyncio.Lock()
        self._total_flushes = 0
        self._total_records_flushed = 0

    @property
    def stream_name(self) -> str:
        return self._stream_name

    @property
    def current_buffer_size(self) -> int:
        return len(self._buffer)

    @property
    def window_elapsed_seconds(self) -> float:
        return time.monotonic() - self._window_start_time

    async def push(self, record: T) -> bool:
        """Push one record and flush outside the lock if count or window threshold is met."""
        sealed: tuple[tuple[T, ...], float] | None = None
        async with self._lock:
            self._buffer.append(record)
            if self._should_flush_unlocked():
                sealed = self._seal_chunk_unlocked(self._batch_size_threshold)
        if sealed is not None:
            await self._flush_sealed(sealed[0], sealed[1])
            return True
        return False

    async def push_many(self, records: Iterable[T]) -> bool:
        """Push multiple records, flushing bounded batch_size_threshold chunks outside the lock."""
        sealed_chunks: list[tuple[tuple[T, ...], float]] = []
        async with self._lock:
            self._buffer.extend(records)
            while len(self._buffer) >= self._batch_size_threshold:
                sealed_chunks.append(self._seal_chunk_unlocked(self._batch_size_threshold))
            if self._buffer and self.window_elapsed_seconds >= self._max_window_seconds:
                sealed_chunks.append(self._seal_chunk_unlocked(len(self._buffer)))

        if not sealed_chunks:
            return False
        await self._flush_sealed_chunks(sealed_chunks)
        return True

    async def flush_if_needed(self) -> bool:
        """Flush buffered items in bounded chunks outside the lock if size or time threshold is met."""
        sealed_chunks: list[tuple[tuple[T, ...], float]] = []
        async with self._lock:
            while len(self._buffer) >= self._batch_size_threshold:
                sealed_chunks.append(self._seal_chunk_unlocked(self._batch_size_threshold))
            if self._buffer and self.window_elapsed_seconds >= self._max_window_seconds:
                sealed_chunks.append(self._seal_chunk_unlocked(len(self._buffer)))
        if not sealed_chunks:
            return False
        await self._flush_sealed_chunks(sealed_chunks)
        return True

    async def flush_all(self) -> int:
        """Force-flush all buffered records in bounded chunks (e.g. graceful shutdown)."""
        sealed_chunks: list[tuple[tuple[T, ...], float]] = []
        async with self._lock:
            while self._buffer:
                take = min(len(self._buffer), self._batch_size_threshold)
                sealed_chunks.append(self._seal_chunk_unlocked(take))

        return await self._flush_sealed_chunks(sealed_chunks)

    def get_metrics(self) -> CoalescerMetrics:
        """Return an immutable snapshot of current buffer and flush metrics."""
        return CoalescerMetrics(
            stream_name=self._stream_name,
            buffered_count=len(self._buffer),
            batch_size_threshold=self._batch_size_threshold,
            window_duration_seconds=self.window_elapsed_seconds,
            total_flushes=self._total_flushes,
            total_records_flushed=self._total_records_flushed,
        )

    def _should_flush_unlocked(self) -> bool:
        if not self._buffer:
            return False
        return (
            len(self._buffer) >= self._batch_size_threshold
            or self.window_elapsed_seconds >= self._max_window_seconds
        )

    def _seal_chunk_unlocked(self, count: int) -> tuple[tuple[T, ...], float]:
        prev_start = self._window_start_time
        items = tuple(self._buffer[:count])
        del self._buffer[:count]
        self._window_start_time = time.monotonic()
        return items, prev_start

    async def _flush_sealed_chunks(
        self,
        sealed_chunks: list[tuple[tuple[T, ...], float]],
    ) -> int:
        total_flushed = 0
        for idx, (items, prev_start) in enumerate(sealed_chunks):
            try:
                await self._flush_sealed(items, prev_start)
                total_flushed += len(items)
            except BaseException:
                remaining_chunks = sealed_chunks[idx + 1 :]
                if remaining_chunks:
                    trailing_items = [item for chunk, _ in remaining_chunks for item in chunk]
                    earliest_start = min(start for _, start in remaining_chunks)
                    async with self._lock:
                        # _flush_sealed already prepended the failed chunk `items`; insert
                        # trailing sealed chunks right after it so FIFO order is preserved.
                        self._buffer = (
                            self._buffer[: len(items)] + trailing_items + self._buffer[len(items) :]
                        )
                        self._window_start_time = min(self._window_start_time, earliest_start)
                raise
        return total_flushed

    async def _flush_sealed(self, items: tuple[T, ...], previous_window_start: float) -> None:
        batch_id = generate_id(EnergyIdPrefix.BATCH_MANIFEST)
        item_count = len(items)
        logger.info(
            "coalescer_flushing_batch",
            stream_name=self._stream_name,
            batch_id=batch_id,
            item_count=item_count,
        )
        try:
            await self._flusher.flush_batch(
                stream_name=self._stream_name,
                batch_id=batch_id,
                records=items,
            )
            async with self._lock:
                self._total_flushes += 1
                self._total_records_flushed += item_count
            logger.info(
                "coalescer_batch_flushed",
                stream_name=self._stream_name,
                batch_id=batch_id,
                item_count=item_count,
            )
        except BaseException as exc:
            async with self._lock:
                self._buffer = list(items) + self._buffer
                self._window_start_time = min(self._window_start_time, previous_window_start)
            if isinstance(exc, asyncio.CancelledError):
                logger.error(
                    "coalescer_batch_flush_cancelled",
                    stream_name=self._stream_name,
                    batch_id=batch_id,
                    item_count=item_count,
                )
            else:
                logger.exception(
                    "coalescer_batch_flush_failed",
                    stream_name=self._stream_name,
                    batch_id=batch_id,
                    item_count=item_count,
                )
            raise
