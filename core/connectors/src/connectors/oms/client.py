"""Low-latency Outage Management System (OMS) REST connector client."""

from __future__ import annotations

from types import MappingProxyType

from connectors.contracts import ConnectorClientPort
from connectors.runtime.context import ConnectorClientBuildContext
from connectors.runtime.rest_client import RestProtocolConnectorClient
from seedwork import DomainError, Result

OMS_INCIDENTS_PATH = "/oms/v1/outages"

_OMS_OPERATIONS = MappingProxyType(
    {
        "publish_incidents": OMS_INCIDENTS_PATH,
        "publish_outages": OMS_INCIDENTS_PATH,
    }
)


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.oms.manifest``."""
    return Result.ok(
        RestProtocolConnectorClient(
            vendor="utility_oms",
            ctx=ctx,
            operation_paths=_OMS_OPERATIONS,
            default_operation_prefix="/oms/v1",
            batch_path=OMS_INCIDENTS_PATH,
        )
    )


__all__ = ["OMS_INCIDENTS_PATH", "build_client"]
