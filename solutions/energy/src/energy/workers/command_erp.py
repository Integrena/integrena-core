"""Runnable production entrypoint for the Command & ERP Orchestration Temporal worker bulkhead.

Invoked by ``Dockerfile.runtime`` (``ENTRYPOINT ["python", "-m"]``) via:
    python -m energy.workers.command_erp [--check-config]
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

import structlog
from temporalio.client import Client

from config import CellSettings
from energy.workers.bulkheads import build_command_erp_worker
from energy.workers.runtime import (
    build_worker_dependencies,
    parse_worker_cli_args,
    run_until_shutdown,
    validate_worker_startup_config,
)

logger = structlog.get_logger(__name__)


async def run_command_erp_worker(settings: CellSettings) -> None:
    """Connect Temporal client and serve the ``commands-erp`` task queue until SIGTERM/SIGINT."""
    deps = build_worker_dependencies(settings)
    try:
        client = await Client.connect(
            settings.temporal_address,
            namespace=settings.temporal_namespace,
        )
        worker = build_command_erp_worker(
            client=client,
            mdm_activities=deps.mdm_activities,
            gem_activities=deps.gem_activities,
            service_order_activities=deps.service_order_activities,
            work_order_activities=deps.work_order_activities,
            meter_asset_activities=deps.meter_asset_activities,
            replay_activities=deps.replay_activities,
            master_data_sync_activities=deps.master_data_sync_activities,
            identity=f"{settings.utility_id}-command-erp-worker",
        )

        async def _serve(shutdown_event: asyncio.Event) -> None:
            async with worker:
                await shutdown_event.wait()

        await run_until_shutdown(_serve, role_name="command-erp", settings=settings)
    finally:
        await deps.aclose()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ``python -m energy.workers.command_erp``."""
    options = parse_worker_cli_args(argv)
    settings = CellSettings.from_env()
    if options.check_config:
        validate_worker_startup_config(settings)
        logger.info(
            "worker_config_validated",
            role="command-erp",
            utility_id=settings.utility_id,
            env=settings.env.value,
            temporal_address=settings.temporal_address,
        )
        return 0
    asyncio.run(run_command_erp_worker(settings))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
