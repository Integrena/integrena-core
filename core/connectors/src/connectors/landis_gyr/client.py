"""Stateless Landis+Gyr Command Center REST connector client."""

from __future__ import annotations

from types import MappingProxyType

from connectors.contracts import ConnectorClientPort
from connectors.runtime.context import ConnectorClientBuildContext
from connectors.runtime.rest_client import RestProtocolConnectorClient
from seedwork import DomainError, Result

_LANDIS_GYR_OPERATIONS = MappingProxyType(
    {
        "extract_slice": "/v1/extracts/intervals",
        "device_command": "/v1/commands/disconnect",
        "on_demand_read": "/v1/reads/on-demand",
    }
)


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.landis_gyr.manifest``."""
    return Result.ok(
        RestProtocolConnectorClient(
            vendor="landis_gyr",
            ctx=ctx,
            operation_paths=_LANDIS_GYR_OPERATIONS,
        )
    )


__all__ = ["build_client"]
