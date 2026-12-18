"""Stateless Zonos HES REST connector client."""

from __future__ import annotations

from types import MappingProxyType

from connectors.contracts import ConnectorClientPort
from connectors.runtime.context import ConnectorClientBuildContext
from connectors.runtime.rest_client import RestProtocolConnectorClient
from seedwork import DomainError, Result

_ZONOS_OPERATIONS = MappingProxyType(
    {
        "extract_slice": "/v1/zonos/extracts",
        "device_command": "/v1/zonos/commands",
        "on_demand_read": "/v1/zonos/reads",
    }
)


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.zonos.manifest``."""
    return Result.ok(
        RestProtocolConnectorClient(
            vendor="zonos",
            ctx=ctx,
            operation_paths=_ZONOS_OPERATIONS,
        )
    )


__all__ = ["build_client"]
