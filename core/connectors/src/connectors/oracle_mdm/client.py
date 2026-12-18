"""Stateless Oracle MDM REST + Claim-Check connector client."""

from __future__ import annotations

from connectors.contracts import ConnectorClientPort
from connectors.runtime.context import ConnectorClientBuildContext
from connectors.runtime.rest_client import RestProtocolConnectorClient
from seedwork import DomainError, Result


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.oracle_mdm.manifest``."""
    return Result.ok(
        RestProtocolConnectorClient(
            vendor="oracle_mdm",
            ctx=ctx,
            default_operation_prefix="/v1",
            batch_path="/v1/batches",
        )
    )


__all__ = ["build_client"]
