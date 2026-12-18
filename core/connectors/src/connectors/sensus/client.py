"""Stateless Sensus FlexNet REST connector client."""

from __future__ import annotations

from types import MappingProxyType

from connectors.contracts import ConnectorClientPort
from connectors.runtime.context import ConnectorClientBuildContext
from connectors.runtime.rest_client import RestProtocolConnectorClient
from seedwork import DomainError, Result

_SENSUS_OPERATIONS = MappingProxyType(
    {
        "extract_slice": "/v1/flexnet/extracts",
        "device_command": "/v1/flexnet/commands",
        "on_demand_read": "/v1/flexnet/reads",
    }
)


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.sensus.manifest``."""
    return Result.ok(
        RestProtocolConnectorClient(
            vendor="sensus",
            ctx=ctx,
            operation_paths=_SENSUS_OPERATIONS,
        )
    )


__all__ = ["build_client"]
