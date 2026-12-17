"""Typed EnergyApiState container stored under app.state.api_host.plugin_extensions."""

from __future__ import annotations

from dataclasses import dataclass

import structlog
from fastapi import Request

from connections import ConnectionRepositoryPort
from energy_ami import SilverReadingsQueryPort
from energy_api_plugin.ports import (
    EnergyOpsStorePort,
    EnergyTemporalOpsPort,
    QuarantineQueryPort,
)
from energy_canonical import (
    DeviceCommandRepositoryPort,
    DisconnectPolicyRepositoryPort,
)
from http_api import (
    IngressTemporalDispatcherPort,
    PlatformOpsStorePort,
    get_api_host,
    raise_http_for_domain_error,
    require_platform_ops_store,
    require_plugin_state,
)
from seedwork import TransientError
from storage import ObjectStoragePort

logger = structlog.get_logger(__name__)

ENERGY_STATE_KEY = "energy"


@dataclass(frozen=True)
class EnergyApiState:
    """Immutable Energy vertical runtime services attached via ApiPluginRuntimeExtensions."""

    ops_store: EnergyOpsStorePort | None = None
    object_storage: ObjectStoragePort | None = None
    quarantine_query: QuarantineQueryPort | None = None
    silver_query: SilverReadingsQueryPort | None = None
    temporal_ops: EnergyTemporalOpsPort | None = None
    ingress_dispatcher: IngressTemporalDispatcherPort | None = None
    connection_repo: ConnectionRepositoryPort | None = None
    disconnect_policy_repo: DisconnectPolicyRepositoryPort | None = None
    device_command_repo: DeviceCommandRepositoryPort | None = None


def require_energy_state(request: Request) -> EnergyApiState:
    """Resolve strongly-typed EnergyApiState from app.state.api_host or fail closed 503."""
    return require_plugin_state(request, ENERGY_STATE_KEY, EnergyApiState)


def require_energy_ops_store(state: EnergyApiState) -> EnergyOpsStorePort:
    """Ensure EnergyOpsStorePort is wired on EnergyApiState or fail closed with HTTP 503."""
    if state.ops_store is None:
        logger.error("energy_ops_store_unconfigured")
        raise_http_for_domain_error(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Energy operational database store is not configured on EnergyApiState.",
                remediation_hint="Attach SqlAlchemyEnergyOpsStore to EnergyApiState at startup.",
            )
        )
    return state.ops_store


def require_host_platform_ops_store(request: Request) -> PlatformOpsStorePort:
    """Resolve Layer-1 PlatformOpsStorePort from unified app.state.api_host or fail closed 503."""
    return require_platform_ops_store(get_api_host(request))
