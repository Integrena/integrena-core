"""Idempotent MDM callback publisher supporting REST Webhook and Kafka via DeliveryLedger."""

from __future__ import annotations

from connections import (
    ConnectionRepositoryPort,
    ConnectionSecretLookupPort,
    JsonMessagePublisherPort,
)
from delivery_ledger import DeliveryExecutorPort, DeliveryReceipt
from energy.entities.models import (
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
)
from energy.workflows.gateways.enterprise.disconnect_commands._mdm_http_delivery import (
    deliver_mdm_http_callback,
)
from energy.workflows.gateways.enterprise.disconnect_commands._mdm_kafka_delivery import (
    deliver_mdm_kafka_callback,
)
from energy.workflows.gateways.enterprise.disconnect_commands._mdm_payload import (
    build_mdm_payload_parts,
)
from energy.workflows.gateways.ports.outbound import MdmCommandCallbackPort
from http_client import HttpClientPort, OAuth2TokenManagerPort
from seedwork import DomainError, Result, ValidationError


class MdmCommandCallbackAdapter(MdmCommandCallbackPort):
    """Idempotent MDM callback publisher supporting REST Webhook and Kafka via DeliveryLedger."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        kafka_publisher: JsonMessagePublisherPort | None = None,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
    ) -> None:
        self._connections = connection_repo
        self._http = http_client
        self._delivery = delivery_executor
        self._kafka = kafka_publisher
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured

    async def deliver_command_callback(
        self,
        *,
        batch: DeviceCommandBatch,
        commands: tuple[DeviceCommand, ...],
        event_kind: str,
        idempotency_key: str,
        correlation_id: str,
    ) -> Result[DeliveryReceipt, DomainError]:
        parts = build_mdm_payload_parts(
            batch=batch,
            commands=commands,
            event_kind=event_kind,
            correlation_id=correlation_id,
        )
        all_conns = await self._connections.list_connections()
        source_slug = batch.source_system.strip().lower()

        if batch.callback_transport is CommandTransport.KAFKA:
            return await deliver_mdm_kafka_callback(
                kafka_publisher=self._kafka,
                delivery_executor=self._delivery,
                all_conns=all_conns,
                source_slug=source_slug,
                batch=batch,
                parts=parts,
                event_kind=event_kind,
                idempotency_key=idempotency_key,
                correlation_id=correlation_id,
            )

        if batch.callback_transport in (CommandTransport.REST, CommandTransport.WEBHOOK):
            return await deliver_mdm_http_callback(
                http_client=self._http,
                delivery_executor=self._delivery,
                secret_provider=self._secrets,
                oauth2_token_manager=self._oauth2_tokens,
                mtls_configured=self._mtls_configured,
                all_conns=all_conns,
                source_slug=source_slug,
                batch=batch,
                command_count=len(commands),
                parts=parts,
                event_kind=event_kind,
                idempotency_key=idempotency_key,
                correlation_id=correlation_id,
            )

        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_MDM_CALLBACK_TRANSPORT",
                message=(
                    f"Unsupported MDM callback transport '{batch.callback_transport.value}' "
                    f"for batch '{batch.id}'."
                ),
                remediation_hint="Use REST, WEBHOOK, or KAFKA for MDM callback_transport.",
            )
        )
