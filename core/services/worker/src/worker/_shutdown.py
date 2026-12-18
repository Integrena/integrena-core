"""Shared SIGTERM/SIGINT graceful shutdown runner for worker loops."""

from __future__ import annotations

import asyncio
import contextlib
import signal
from collections.abc import Awaitable, Callable

import structlog

from config import RuntimeSettings

logger = structlog.get_logger(__name__)


async def run_until_shutdown(
    runner: Callable[[asyncio.Event], Awaitable[None]],
    *,
    role_name: str,
    settings: RuntimeSettings,
) -> None:
    """Run an async worker loop until SIGTERM/SIGINT, logging structured lifecycle events."""
    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _request_shutdown(sig_name: str) -> None:
        logger.info(
            "worker_shutdown_signal_received",
            role=role_name,
            instance_id=settings.instance_id,
            env=settings.env.value,
            signal=sig_name,
        )
        shutdown_event.set()

    installed_signals: list[signal.Signals] = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, _request_shutdown, sig.name)
            installed_signals.append(sig)

    logger.info(
        "worker_starting",
        role=role_name,
        instance_id=settings.instance_id,
        env=settings.env.value,
        temporal_address=settings.temporal_address,
    )
    try:
        await runner(shutdown_event)
    finally:
        for sig in installed_signals:
            with contextlib.suppress(NotImplementedError):
                loop.remove_signal_handler(sig)
        logger.info(
            "worker_stopped",
            role=role_name,
            instance_id=settings.instance_id,
            env=settings.env.value,
        )


__all__ = ["run_until_shutdown"]
