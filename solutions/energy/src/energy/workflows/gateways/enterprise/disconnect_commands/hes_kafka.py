"""Kafka HES command publisher reusing platform/pubsub via JsonMessagePublisherPort."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from connections import ConnectionSpec, JsonMessagePublisherPort
from delivery_ledger import DeliveryExecutorPort, DeliveryReceipt
from energy.entities.models import (
    CommandTransport,
    DeviceCommand,
    DeviceCommandType,
    HesDispatchMode,
)
from energy.workflows.gateways.enterprise.disconnect_commands._shared import (
    encode_json_bytes,
    execute_kafka_ledger_delivery,
    utc_now,
)
from energy.workflows.gateways.ports.outbound import (
    HesCommandCancelResult,
    HesCommandDispatchResult,
)
from seedwork import DomainError, JsonDict, Result

_DEFAULT_HES_COMMANDS_TOPIC_PREFIX = "energy.hes.commands"
_HES_COMMAND_REQUESTED_EVENT_TYPE = "hes.device_command.requested"
_HES_COMMAND_CANCEL_EVENT_TYPE = "hes.device_command.cancel"


def _resolve_hes_kafka_topic(connection: ConnectionSpec, hes_vendor: str) -> str:
    configured = connection.public_config_json.get("command_topic")
    if isinstance(configured, str) and configured.strip():
        return configured.strip()
    return f"{_DEFAULT_HES_COMMANDS_TOPIC_PREFIX}.{hes_vendor.strip().lower()}"


class KafkaHesDeviceCommandAdapter:
    """Kafka HES command publisher reusing platform/pubsub via JsonMessagePublisherPort."""

    def __init__(
        self,
        *,
        publisher: JsonMessagePublisherPort,
        delivery_executor: DeliveryExecutorPort,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._publisher = publisher
        self._delivery = delivery_executor
        self._clock = clock

    async def _publish_via_ledger(
        self,
        *,
        connection: ConnectionSpec,
        topic: str,
        event_type: str,
        idempotency_key: str,
        target_system: str,
        batch_id: str,
        command: DeviceCommand,
        correlation_id: str,
        payload_dict: JsonDict,
        fallback_ack_id: str,
    ) -> Result[DeliveryReceipt, DomainError]:
        return await execute_kafka_ledger_delivery(
            kafka_publisher=self._publisher,
            delivery_executor=self._delivery,
            connection=connection,
            topic=topic,
            key=command.meter_serial,
            event_type=event_type,
            headers={"event_type": event_type, "command_id": command.id},
            idempotency_key=idempotency_key,
            target_system=target_system,
            batch_id=batch_id,
            record_count=1,
            payload_dict=payload_dict,
            payload_bytes=encode_json_bytes(payload_dict),
            correlation_id=correlation_id,
            fallback_ack_id=fallback_ack_id,
        )

    async def dispatch_to_connection(
        self,
        *,
        connection: ConnectionSpec,
        batch_id: str,
        command: DeviceCommand,
        hes_vendor: str,
        hes_device_id: str,
        command_type: DeviceCommandType,
        correlation_id: str,
        expires_at_utc: datetime,
    ) -> Result[HesCommandDispatchResult, DomainError]:
        topic = _resolve_hes_kafka_topic(connection, hes_vendor)
        clean_vendor = hes_vendor.strip().lower()
        payload_dict: JsonDict = {
            "event_type": _HES_COMMAND_REQUESTED_EVENT_TYPE,
            "command_id": command.id,
            "external_command_id": command.external_command_id,
            "batch_id": batch_id,
            "meter_serial": command.meter_serial,
            "hes_device_id": hes_device_id,
            "hes_vendor": clean_vendor,
            "command_type": command_type.value,
            "expires_at_utc": expires_at_utc.astimezone(UTC).isoformat(),
            "correlation_id": correlation_id,
        }
        exec_res = await self._publish_via_ledger(
            connection=connection,
            topic=topic,
            event_type=_HES_COMMAND_REQUESTED_EVENT_TYPE,
            idempotency_key=f"hes_cmd:{clean_vendor}:{command.id}",
            target_system=clean_vendor,
            batch_id=batch_id,
            command=command,
            correlation_id=correlation_id,
            payload_dict=payload_dict,
            fallback_ack_id=command.id,
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        return Result.ok(
            HesCommandDispatchResult(
                hes_vendor=clean_vendor,
                hes_connection_id=connection.id,
                hes_transport=CommandTransport.KAFKA,
                hes_command_id=command.id,
                dispatch_mode=HesDispatchMode.ASYNC_ACCEPTED,
                dispatched_at_utc=self._clock().astimezone(UTC),
                delivery_ledger_id=receipt.delivery_ledger_id,
                was_idempotent_replay=receipt.was_idempotent_replay,
            )
        )

    async def cancel_on_connection(
        self,
        *,
        connection: ConnectionSpec,
        batch_id: str,
        command: DeviceCommand,
        reason: str,
        correlation_id: str,
    ) -> Result[HesCommandCancelResult, DomainError]:
        hes_vendor = (command.hes_vendor or connection.vendor).strip().lower()
        hes_cmd_id = (command.hes_command_id or command.id).strip()
        topic = _resolve_hes_kafka_topic(connection, hes_vendor)
        payload_dict: JsonDict = {
            "event_type": _HES_COMMAND_CANCEL_EVENT_TYPE,
            "command_id": command.id,
            "hes_command_id": hes_cmd_id,
            "batch_id": batch_id,
            "meter_serial": command.meter_serial,
            "reason": reason,
            "correlation_id": correlation_id,
        }
        exec_res = await self._publish_via_ledger(
            connection=connection,
            topic=topic,
            event_type=_HES_COMMAND_CANCEL_EVENT_TYPE,
            idempotency_key=f"hes_cancel:{hes_vendor}:{command.id}",
            target_system=hes_vendor,
            batch_id=batch_id,
            command=command,
            correlation_id=correlation_id,
            payload_dict=payload_dict,
            fallback_ack_id=f"cancel:{hes_cmd_id}",
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        return Result.ok(
            HesCommandCancelResult(
                hes_vendor=hes_vendor,
                hes_command_id=hes_cmd_id,
                cancelled=True,
                detail="Best-effort Kafka cancel published to HES.",
                delivery_ledger_id=receipt.delivery_ledger_id,
            )
        )
