"""Runnable production entrypoint for dedicated Per-HES rate-limited Temporal workers.

Invoked by ``Dockerfile.runtime`` (``ENTRYPOINT ["python", "-m"]``) via:
    python -m energy.workers.hes_vendor --vendor itron [--max-rps 10] [--check-config]
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

import structlog
from temporalio.client import Client

from config import CellSettings
from energy.workers.bulkheads import build_hes_vendor_worker
from energy.workers.runtime import (
    build_worker_dependencies,
    parse_worker_cli_args,
    run_until_shutdown,
    validate_worker_startup_config,
)

logger = structlog.get_logger(__name__)


async def run_hes_vendor_worker(
    settings: CellSettings,
    *,
    vendor: str,
    max_rps: float | None = None,
) -> None:
    """Connect Temporal client and serve the dedicated ``hes-<vendor>`` rate-limited queue."""
    deps = build_worker_dependencies(settings)
    try:
        client = await Client.connect(
            settings.temporal_address,
            namespace=settings.temporal_namespace,
        )
        worker = build_hes_vendor_worker(
            client=client,
            hes_vendor=vendor,
            mdm_activities=deps.mdm_activities,
            max_requests_per_second=max_rps,
            identity=f"{settings.utility_id}-hes-{vendor}-worker",
        )

        async def _serve(shutdown_event: asyncio.Event) -> None:
            async with worker:
                await shutdown_event.wait()

        await run_until_shutdown(_serve, role_name=f"hes-{vendor}", settings=settings)
    finally:
        await deps.aclose()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ``python -m energy.workers.hes_vendor``."""
    options = parse_worker_cli_args(argv, require_vendor=True)
    if options.vendor is None:
        raise ValueError("HES vendor is required.")
    settings = CellSettings.from_env()
    if options.check_config:
        validate_worker_startup_config(settings)
        logger.info(
            "worker_config_validated",
            role=f"hes-{options.vendor}",
            utility_id=settings.utility_id,
            env=settings.env.value,
            hes_vendor=options.vendor,
            max_rps=options.max_rps,
        )
        return 0
    asyncio.run(
        run_hes_vendor_worker(
            settings,
            vendor=options.vendor,
            max_rps=options.max_rps,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
