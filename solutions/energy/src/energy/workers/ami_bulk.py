"""Runnable production entrypoint for the High-RAM AMI Bulk Temporal worker bulkhead.

Invoked by ``Dockerfile.runtime`` (``ENTRYPOINT ["python", "-m"]``) via:
    python -m energy.workers.ami_bulk [--check-config]
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

import structlog
from temporalio.client import Client

from config import CellSettings
from energy.workers.bulkheads import build_ami_bulk_worker
from energy.workers.runtime import (
    build_worker_dependencies,
    parse_worker_cli_args,
    run_until_shutdown,
    validate_worker_startup_config,
)

logger = structlog.get_logger(__name__)


async def run_ami_bulk_worker(settings: CellSettings) -> None:
    """Connect Temporal client and serve the ``ami-bulk`` task queue until SIGTERM/SIGINT."""
    deps = build_worker_dependencies(settings)
    try:
        client = await Client.connect(
            settings.temporal_address,
            namespace=settings.temporal_namespace,
        )
        worker = build_ami_bulk_worker(
            client=client,
            mdm_activities=deps.mdm_activities,
            identity=f"{settings.utility_id}-ami-bulk-worker",
        )

        async def _serve(shutdown_event: asyncio.Event) -> None:
            async with worker:
                await shutdown_event.wait()

        await run_until_shutdown(_serve, role_name="ami-bulk", settings=settings)
    finally:
        await deps.aclose()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ``python -m energy.workers.ami_bulk``."""
    options = parse_worker_cli_args(argv)
    settings = CellSettings.from_env()
    if options.check_config:
        validate_worker_startup_config(settings)
        logger.info(
            "worker_config_validated",
            role="ami-bulk",
            utility_id=settings.utility_id,
            env=settings.env.value,
            temporal_address=settings.temporal_address,
            object_store_scheme=settings.object_store_scheme.value,
        )
        return 0
    asyncio.run(run_ami_bulk_worker(settings))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
