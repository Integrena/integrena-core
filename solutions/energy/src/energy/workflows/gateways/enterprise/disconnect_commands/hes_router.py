"""Protocol-dispatched HES command adapter routing by active ConnectionSpec.protocol."""

from __future__ import annotations

from datetime import datetime
from types import MappingProxyType

from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
)
from energy.entities.models import (
    ConnectionCategory,
    DeviceCommand,
    DeviceCommandType,
)
from energy.workflows.gateways.enterprise.disconnect_commands._shared import (
    HesConnectionTransportPort,
)
from energy.workflows.gateways.ports.outbound import (
    HesCommandCancelResult,
    HesCommandDispatchResult,
    HesDeviceCommandPort,
)
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError


def _find_active_hes_connection(
    connections: tuple[ConnectionSpec, ...],
    *,
    hes_vendor: str,
) -> ConnectionSpec | None:
    vendor_norm = hes_vendor.strip().lower()
    for conn in connections:
        if (
            conn.status is ConnectionStatus.ACTIVE
            and conn.category == ConnectionCategory.HES.value
            and conn.vendor.strip().lower() == vendor_norm
        ):
            return conn
    return None


class ConnectionRoutedHesCommandAdapter(HesDeviceCommandPort):
    """Protocol-dispatched HES command adapter routing by active ConnectionSpec.protocol."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        rest_adapter: HesConnectionTransportPort,
        kafka_adapter: HesConnectionTransportPort | None = None,
    ) -> None:
        self._connections = connection_repo
        self._transports: MappingProxyType[
            ConnectionProtocol, HesConnectionTransportPort | None
        ] = MappingProxyType(
            {
                ConnectionProtocol.REST: rest_adapter,
                ConnectionProtocol.KAFKA: kafka_adapter,
            }
        )

    async def _resolve_connection(
        self, *, hes_vendor: str, hes_connection_id: str | None
    ) -> Result[ConnectionSpec, DomainError]:
        if hes_connection_id and hes_connection_id.strip():
            conn = await self._connections.get_by_id(hes_connection_id.strip())
            if conn is None or conn.status is not ConnectionStatus.ACTIVE:
                return Result.fail(
                    NotFoundError(
                        code="HES_CONNECTION_NOT_FOUND",
                        message=(
                            f"Explicit HES connection '{hes_connection_id}' is missing or inactive "
                            f"for vendor '{hes_vendor}'."
                        ),
                        remediation_hint=(
                            "Re-activate the bound HES connection or update meter bindings."
                        ),
                    )
                )
            return Result.ok(conn)
        all_conns = await self._connections.list_connections()
        conn = _find_active_hes_connection(all_conns, hes_vendor=hes_vendor)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="HES_CONNECTION_NOT_FOUND",
                    message=f"No active HES connection found for vendor '{hes_vendor}'.",
                    remediation_hint=(
                        "Configure an active REST or KAFKA connection for this HES vendor."
                    ),
                )
            )
        return Result.ok(conn)

    def _resolve_transport(
        self,
        conn: ConnectionSpec,
        *,
        operation_label: str,
    ) -> Result[HesConnectionTransportPort, DomainError]:
        if conn.protocol not in self._transports:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_HES_COMMAND_PROTOCOL",
                    message=(
                        f"HES connection '{conn.slug}' uses unsupported protocol "
                        f"'{conn.protocol.value}' for {operation_label}."
                    ),
                    remediation_hint="Use REST or KAFKA protocol on HES connections.",
                )
            )
        transport = self._transports[conn.protocol]
        if transport is None:
            return Result.fail(
                TransientError(
                    code="KAFKA_HES_PUBLISHER_UNAVAILABLE",
                    message=f"Kafka publisher is not configured for HES '{conn.slug}'.",
                    remediation_hint="Wire MessagePublisherPort on worker dependencies.",
                )
            )
        return Result.ok(transport)

    async def dispatch_device_command(
        self,
        *,
        batch_id: str,
        command: DeviceCommand,
        hes_vendor: str,
        hes_device_id: str,
        hes_connection_id: str | None,
        command_type: DeviceCommandType,
        correlation_id: str,
        expires_at_utc: datetime,
    ) -> Result[HesCommandDispatchResult, DomainError]:
        conn_res = await self._resolve_connection(
            hes_vendor=hes_vendor,
            hes_connection_id=hes_connection_id,
        )
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        conn = conn_res.unwrap()
        transport_res = self._resolve_transport(conn, operation_label="device commands")
        if transport_res.is_err:
            return Result.fail(transport_res.unwrap_err())
        return await transport_res.unwrap().dispatch_to_connection(
            connection=conn,
            batch_id=batch_id,
            command=command,
            hes_vendor=hes_vendor,
            hes_device_id=hes_device_id,
            command_type=command_type,
            correlation_id=correlation_id,
            expires_at_utc=expires_at_utc,
        )

    async def cancel_device_command(
        self,
        *,
        batch_id: str,
        command: DeviceCommand,
        reason: str,
        correlation_id: str,
    ) -> Result[HesCommandCancelResult, DomainError]:
        hes_vendor = (command.hes_vendor or "").strip().lower()
        if not hes_vendor:
            return Result.fail(
                ValidationError(
                    code="MISSING_HES_VENDOR",
                    message=f"Command '{command.id}' has no assigned hes_vendor to cancel.",
                    remediation_hint="Only cancel commands that were dispatched to a vendor HES.",
                )
            )
        conn_res = await self._resolve_connection(
            hes_vendor=hes_vendor,
            hes_connection_id=command.hes_connection_id,
        )
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        conn = conn_res.unwrap()
        transport_res = self._resolve_transport(conn, operation_label="command cancel")
        if transport_res.is_err:
            return Result.fail(transport_res.unwrap_err())
        return await transport_res.unwrap().cancel_on_connection(
            connection=conn,
            batch_id=batch_id,
            command=command,
            reason=reason,
            correlation_id=correlation_id,
        )
