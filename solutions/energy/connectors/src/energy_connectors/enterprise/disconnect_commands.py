"""Multi-transport remote disconnect HES dispatch, live CIS billing, and MDM callback adapters."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from urllib.parse import quote, urlparse

import structlog

from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    ConnectionStatus,
    resolve_connection_auth,
)
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryReceipt,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy_canonical import (
    CommandTransport,
    ConnectionCategory,
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
    MeterBillingStatusSnapshot,
)
from energy_connectors.ports.outbound import (
    CisBillingPort,
    CommandMessagePublisherPort,
    HesCommandCancelResult,
    HesCommandDispatchResult,
    HesDeviceCommandPort,
    MdmCommandCallbackPort,
    to_delivery_failure,
)
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import (
    build_http_status_failure,
    extract_ack_id,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
)
from security import scrub_string_value
from seedwork import (
    DomainError,
    JsonDict,
    JsonValue,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)

logger = structlog.get_logger(__name__)

_DEFAULT_HES_COMMANDS_TOPIC_PREFIX = "energy.hes.commands"
_DEFAULT_MDM_CALLBACK_TOPIC = "energy.mdm.command_callbacks"
_HES_COMMAND_REQUESTED_EVENT_TYPE = "hes.device_command.requested"
_HES_COMMAND_CANCEL_EVENT_TYPE = "hes.device_command.cancel"
_CIS_BILLING_CHUNK_SIZE = 250
_MDM_CALLBACK_MAX_BYTES = 750_000


def _sanitize_header_value(value: str, *, max_len: int = 128) -> str:
    cleaned = "".join(ch for ch in value if 32 <= ord(ch) < 127).strip()
    return cleaned[:max_len]


def _normalized_origin(url: str) -> tuple[str, str, int] | None:
    stripped = url.strip()
    if not stripped or any(ord(ch) < 32 or ord(ch) == 127 or ch == "\\" for ch in stripped):
        return None
    parsed = urlparse(stripped)
    if parsed.username is not None or parsed.password is not None:
        return None
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if scheme not in ("http", "https") or not host:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    if port is None:
        port = 443 if scheme == "https" else 80
    return (scheme, host, port)


def _strict_cis_bool(item: JsonDict, key: str) -> bool | None:
    if key not in item or item[key] is None:
        return False
    val = item[key]
    return val if isinstance(val, bool) else None


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _encode_json_bytes(payload: JsonDict) -> bytes:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")


def _extract_hes_terminal_outcome(
    resp_json: JsonDict,
) -> tuple[DeviceCommandStatus, DisconnectReasonCode, str]:
    raw_status = str(resp_json.get("status") or "").strip().upper()
    detail = str(
        resp_json.get("detail") or resp_json.get("message") or resp_json.get("outcome_detail") or ""
    ).strip()
    if raw_status in ("SUCCEEDED", "SUCCESS", "DISCONNECTED", "COMPLETED", "OK"):
        return (
            DeviceCommandStatus.SUCCEEDED,
            DisconnectReasonCode.HES_DISCONNECTED,
            detail or "HES confirmed synchronous meter disconnect.",
        )
    raw_reason = (
        str(resp_json.get("reason_code") or resp_json.get("error_code") or "").strip().upper()
    )
    reason = DisconnectReasonCode.FAILED_COMM_ERROR
    if raw_reason:
        try:
            reason = DisconnectReasonCode(raw_reason)
        except ValueError:
            if (
                "NO_RELAY" in raw_reason
                or "NO_DISCONNECT" in raw_reason
                or "UNSUPPORTED" in raw_reason
            ):
                reason = DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY
            elif "RELAY" in raw_reason:
                reason = DisconnectReasonCode.FAILED_RELAY_FAULT
    if not raw_status:
        return (
            DeviceCommandStatus.FAILED,
            reason,
            detail or "HES synchronous response omitted required 'status' field (fail-closed).",
        )
    return (
        DeviceCommandStatus.FAILED,
        reason,
        detail or f"HES returned synchronous failure status '{raw_status}'.",
    )


def _classify_rest_dispatch_response(
    *,
    http_status_code: int | None,
    resp_json: JsonDict | None,
) -> tuple[HesDispatchMode, tuple[DeviceCommandStatus, DisconnectReasonCode, str] | None]:
    payload = resp_json or {}
    raw_mode = str(payload.get("dispatch_mode") or "").strip().upper()
    if http_status_code == 202 or raw_mode == HesDispatchMode.ASYNC_ACCEPTED.value:
        return HesDispatchMode.ASYNC_ACCEPTED, None
    return HesDispatchMode.SYNC_TERMINAL, _extract_hes_terminal_outcome(payload)


def _extract_hes_command_ack_id(resp_json: JsonDict, *, fallback: str) -> str:
    explicit = resp_json.get("hes_command_id")
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip()
    return extract_ack_id(resp_json, fallback=fallback)


def _resolve_hes_command_endpoint(base_url: str) -> str:
    trimmed = base_url.strip().rstrip("/")
    if trimmed.endswith("/commands"):
        return trimmed
    return f"{trimmed}/commands"


def _resolve_hes_cancel_endpoint(base_url: str, hes_command_id: str) -> str:
    commands_url = _resolve_hes_command_endpoint(base_url)
    return f"{commands_url}/{quote(hes_command_id.strip(), safe='')}/cancel"


def _resolve_hes_kafka_topic(connection: ConnectionSpec, hes_vendor: str) -> str:
    configured = connection.public_config_json.get("command_topic")
    if isinstance(configured, str) and configured.strip():
        return configured.strip()
    return f"{_DEFAULT_HES_COMMANDS_TOPIC_PREFIX}.{hes_vendor.strip().lower()}"


def _resolve_cis_billing_endpoint(base_url: str) -> str:
    trimmed = base_url.strip().rstrip("/")
    if trimmed.endswith("/billing-status"):
        return trimmed
    return f"{trimmed}/accounts/billing-status"


def _serialize_command_for_mdm(cmd: DeviceCommand) -> JsonDict:
    return {
        "command_id": cmd.id,
        "external_command_id": cmd.external_command_id,
        "meter_serial": cmd.meter_serial,
        "service_point_code": cmd.service_point_code,
        "account_number": cmd.account_number,
        "hes_vendor": cmd.hes_vendor,
        "hes_command_id": cmd.hes_command_id,
        "status": cmd.status.value,
        "outcome_reason_code": (
            cmd.outcome_reason_code.value if cmd.outcome_reason_code is not None else None
        ),
        "outcome_detail": cmd.outcome_detail,
        "dispatched_at_utc": (
            cmd.dispatched_at_utc.isoformat() if cmd.dispatched_at_utc is not None else None
        ),
        "completed_at_utc": (
            cmd.completed_at_utc.isoformat() if cmd.completed_at_utc is not None else None
        ),
    }


def _find_hes_connection(
    connections: tuple[ConnectionSpec, ...],
    *,
    hes_vendor: str,
    hes_connection_id: str | None,
) -> ConnectionSpec | None:
    if hes_connection_id:
        for conn in connections:
            if conn.id == hes_connection_id and conn.status is ConnectionStatus.ACTIVE:
                return conn
    vendor_norm = hes_vendor.strip().lower()
    for conn in connections:
        if (
            conn.status is ConnectionStatus.ACTIVE
            and conn.category == ConnectionCategory.HES.value
            and conn.vendor.strip().lower() == vendor_norm
        ):
            return conn
    return None


class RestHesDeviceCommandAdapter:
    """REST HES remote disconnect dispatcher supporting Sync (200) and Async (202) vendors."""

    def __init__(
        self,
        *,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._http = http_client
        self._delivery = delivery_executor
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured
        self._clock = clock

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
        auth_res = await resolve_connection_auth(
            connection_id=connection.id,
            auth_type=connection.auth_type,
            secret_ref=connection.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            return Result.fail(auth_res.unwrap_err())
        resolved_auth = auth_res.unwrap()

        endpoint_url = _resolve_hes_command_endpoint(connection.endpoint_url)
        idempotency_key = f"hes_cmd:{hes_vendor.strip().lower()}:{command.id}"
        payload_dict: JsonDict = {
            "command_id": command.id,
            "external_command_id": command.external_command_id,
            "batch_id": batch_id,
            "meter_serial": command.meter_serial,
            "hes_device_id": hes_device_id,
            "command_type": command_type.value,
            "expires_at_utc": expires_at_utc.astimezone(UTC).isoformat(),
            "correlation_id": correlation_id,
        }
        payload_bytes = _encode_json_bytes(payload_dict)
        headers: dict[str, str] = {
            **resolved_auth.headers,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": idempotency_key,
            "X-Correlation-Id": _sanitize_header_value(correlation_id),
        }

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            resp_res = await self._http.request(
                "POST",
                endpoint_url,
                headers=headers,
                content=payload_bytes,
            )
            if resp_res.is_err:
                err = resp_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                    )
                )
            snap = resp_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                failure = build_http_status_failure(
                    error_code_prefix="HES_CMD",
                    target_label=f"HES {hes_vendor}",
                    snapshot=snap,
                    resp_json=resp_json,
                )
                return Result.fail(to_delivery_failure(failure))

            ack_id = _extract_hes_command_ack_id(resp_json, fallback=command.id)
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=snap.status_code,
                    external_ack_id=ack_id,
                    response_payload_json=resp_json,
                )
            )

        exec_res = await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=hes_vendor.strip().lower(),
                transport=DeliveryTransport.REST,
                source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
                source_ref_id=batch_id,
                record_count=1,
                payload_bytes=payload_bytes,
                correlation_id=correlation_id,
                request_payload_json=payload_dict,
                payload_extension="json",
            ),
            _send,
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        now = self._clock().astimezone(UTC)
        dispatch_mode, terminal_tuple = _classify_rest_dispatch_response(
            http_status_code=receipt.http_status_code,
            resp_json=receipt.response_payload_json,
        )
        return Result.ok(
            HesCommandDispatchResult(
                hes_vendor=hes_vendor.strip().lower(),
                hes_connection_id=connection.id,
                hes_transport=CommandTransport.REST,
                hes_command_id=receipt.external_ack_id or command.id,
                dispatch_mode=dispatch_mode,
                dispatched_at_utc=now,
                terminal_status=terminal_tuple[0] if terminal_tuple is not None else None,
                outcome_reason_code=terminal_tuple[1] if terminal_tuple is not None else None,
                outcome_detail=terminal_tuple[2] if terminal_tuple is not None else None,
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
        auth_res = await resolve_connection_auth(
            connection_id=connection.id,
            auth_type=connection.auth_type,
            secret_ref=connection.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            return Result.fail(auth_res.unwrap_err())
        resolved_auth = auth_res.unwrap()

        cancel_url = _resolve_hes_cancel_endpoint(connection.endpoint_url, hes_cmd_id)
        idempotency_key = f"hes_cancel:{hes_vendor}:{command.id}"
        payload_dict: JsonDict = {
            "command_id": command.id,
            "hes_command_id": hes_cmd_id,
            "batch_id": batch_id,
            "meter_serial": command.meter_serial,
            "reason": reason,
            "correlation_id": correlation_id,
        }
        payload_bytes = _encode_json_bytes(payload_dict)
        headers: dict[str, str] = {
            **resolved_auth.headers,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": idempotency_key,
            "X-Correlation-Id": _sanitize_header_value(correlation_id),
        }

        async def _send_cancel() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            resp_res = await self._http.request(
                "POST",
                cancel_url,
                headers=headers,
                content=payload_bytes,
            )
            if resp_res.is_err:
                err = resp_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                    )
                )
            snap = resp_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                failure = build_http_status_failure(
                    error_code_prefix="HES_CANCEL",
                    target_label=f"HES {hes_vendor} cancel",
                    snapshot=snap,
                    resp_json=resp_json,
                )
                return Result.fail(to_delivery_failure(failure))
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=snap.status_code,
                    external_ack_id=extract_ack_id(resp_json, fallback=f"cancel:{hes_cmd_id}"),
                    response_payload_json=resp_json,
                )
            )

        exec_res = await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=hes_vendor,
                transport=DeliveryTransport.REST,
                source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
                source_ref_id=batch_id,
                record_count=1,
                payload_bytes=payload_bytes,
                correlation_id=correlation_id,
                request_payload_json=payload_dict,
                payload_extension="json",
            ),
            _send_cancel,
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        resp_body = receipt.response_payload_json or {}
        raw_cancelled = resp_body.get("cancelled")
        cancelled = raw_cancelled if isinstance(raw_cancelled, bool) else True
        raw_detail = resp_body.get("detail") or resp_body.get("message")
        detail = (
            raw_detail.strip()
            if isinstance(raw_detail, str) and raw_detail.strip()
            else (
                "Best-effort REST cancel delivered to HES."
                if cancelled
                else "HES reported command could not be cancelled (already terminal or unknown)."
            )
        )
        return Result.ok(
            HesCommandCancelResult(
                hes_vendor=hes_vendor,
                hes_command_id=hes_cmd_id,
                cancelled=cancelled,
                detail=detail,
                delivery_ledger_id=receipt.delivery_ledger_id,
            )
        )


class KafkaHesDeviceCommandAdapter:
    """Kafka HES command publisher reusing platform/pubsub via CommandMessagePublisherPort."""

    def __init__(
        self,
        *,
        publisher: CommandMessagePublisherPort,
        delivery_executor: DeliveryExecutorPort,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._publisher = publisher
        self._delivery = delivery_executor
        self._clock = clock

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
        idempotency_key = f"hes_cmd:{clean_vendor}:{command.id}"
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
        payload_bytes = _encode_json_bytes(payload_dict)

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            pub_res = await self._publisher.publish_json(
                topic=topic,
                key=command.meter_serial,
                payload_bytes=payload_bytes,
                correlation_id=correlation_id,
                headers={
                    "event_type": _HES_COMMAND_REQUESTED_EVENT_TYPE,
                    "command_id": command.id,
                },
                event_type=_HES_COMMAND_REQUESTED_EVENT_TYPE,
                connection=connection,
            )
            if pub_res.is_err:
                err = pub_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                    )
                )
            msg_ack = pub_res.unwrap()
            return Result.ok(
                DeliveryTransportOutcome(
                    external_ack_id=msg_ack or command.id,
                    response_payload_json={"topic": topic, "message_id": msg_ack},
                )
            )

        exec_res = await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=hes_vendor.strip().lower(),
                transport=DeliveryTransport.KAFKA,
                source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
                source_ref_id=batch_id,
                record_count=1,
                payload_bytes=payload_bytes,
                correlation_id=correlation_id,
                request_payload_json=payload_dict,
                payload_extension="json",
            ),
            _send,
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        return Result.ok(
            HesCommandDispatchResult(
                hes_vendor=hes_vendor.strip().lower(),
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
        idempotency_key = f"hes_cancel:{hes_vendor}:{command.id}"
        payload_dict: JsonDict = {
            "event_type": _HES_COMMAND_CANCEL_EVENT_TYPE,
            "command_id": command.id,
            "hes_command_id": hes_cmd_id,
            "batch_id": batch_id,
            "meter_serial": command.meter_serial,
            "reason": reason,
            "correlation_id": correlation_id,
        }
        payload_bytes = _encode_json_bytes(payload_dict)

        async def _send_cancel() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            pub_res = await self._publisher.publish_json(
                topic=topic,
                key=command.meter_serial,
                payload_bytes=payload_bytes,
                correlation_id=correlation_id,
                headers={
                    "event_type": _HES_COMMAND_CANCEL_EVENT_TYPE,
                    "command_id": command.id,
                },
                event_type=_HES_COMMAND_CANCEL_EVENT_TYPE,
                connection=connection,
            )
            if pub_res.is_err:
                err = pub_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                    )
                )
            msg_ack = pub_res.unwrap()
            return Result.ok(
                DeliveryTransportOutcome(
                    external_ack_id=msg_ack or f"cancel:{hes_cmd_id}",
                    response_payload_json={"topic": topic, "message_id": msg_ack},
                )
            )

        exec_res = await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=hes_vendor,
                transport=DeliveryTransport.KAFKA,
                source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
                source_ref_id=batch_id,
                record_count=1,
                payload_bytes=payload_bytes,
                correlation_id=correlation_id,
                request_payload_json=payload_dict,
                payload_extension="json",
            ),
            _send_cancel,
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


class ConnectionRoutedHesCommandAdapter(HesDeviceCommandPort):
    """Protocol-dispatched HES command adapter routing by active ConnectionSpec.protocol."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        rest_adapter: RestHesDeviceCommandAdapter,
        kafka_adapter: KafkaHesDeviceCommandAdapter | None = None,
    ) -> None:
        self._connections = connection_repo
        self._rest = rest_adapter
        self._kafka = kafka_adapter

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
        conn = _find_hes_connection(
            all_conns,
            hes_vendor=hes_vendor,
            hes_connection_id=None,
        )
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
        if conn.protocol is ConnectionProtocol.REST:
            return await self._rest.dispatch_to_connection(
                connection=conn,
                batch_id=batch_id,
                command=command,
                hes_vendor=hes_vendor,
                hes_device_id=hes_device_id,
                command_type=command_type,
                correlation_id=correlation_id,
                expires_at_utc=expires_at_utc,
            )
        if conn.protocol is ConnectionProtocol.KAFKA:
            if self._kafka is None:
                return Result.fail(
                    TransientError(
                        code="KAFKA_HES_PUBLISHER_UNAVAILABLE",
                        message=f"Kafka publisher is not configured for HES '{conn.slug}'.",
                        remediation_hint="Wire MessagePublisherPort on worker dependencies.",
                    )
                )
            return await self._kafka.dispatch_to_connection(
                connection=conn,
                batch_id=batch_id,
                command=command,
                hes_vendor=hes_vendor,
                hes_device_id=hes_device_id,
                command_type=command_type,
                correlation_id=correlation_id,
                expires_at_utc=expires_at_utc,
            )
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_HES_COMMAND_PROTOCOL",
                message=(
                    f"HES connection '{conn.slug}' uses unsupported protocol "
                    f"'{conn.protocol.value}' for device commands."
                ),
                remediation_hint="Use REST or KAFKA protocol on HES connections.",
            )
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
        if conn.protocol is ConnectionProtocol.REST:
            return await self._rest.cancel_on_connection(
                connection=conn,
                batch_id=batch_id,
                command=command,
                reason=reason,
                correlation_id=correlation_id,
            )
        if conn.protocol is ConnectionProtocol.KAFKA:
            if self._kafka is None:
                return Result.fail(
                    TransientError(
                        code="KAFKA_HES_PUBLISHER_UNAVAILABLE",
                        message=f"Kafka publisher is not configured for HES '{conn.slug}'.",
                        remediation_hint="Wire MessagePublisherPort on worker dependencies.",
                    )
                )
            return await self._kafka.cancel_on_connection(
                connection=conn,
                batch_id=batch_id,
                command=command,
                reason=reason,
                correlation_id=correlation_id,
            )
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_HES_COMMAND_PROTOCOL",
                message=(
                    f"HES connection '{conn.slug}' uses unsupported protocol "
                    f"'{conn.protocol.value}' for command cancel."
                ),
                remediation_hint="Use REST or KAFKA protocol on HES connections.",
            )
        )


class RestCisBillingAdapter(CisBillingPort):
    """Fail-closed live CIS / Billing status client querying active CIS REST connection."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        http_client: HttpClientPort,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
    ) -> None:
        self._connections = connection_repo
        self._http = http_client
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured

    async def fetch_billing_status(
        self,
        account_numbers: tuple[str, ...],
        *,
        correlation_id: str,
    ) -> Result[dict[str, MeterBillingStatusSnapshot], DomainError]:
        cleaned = tuple(dict.fromkeys(a.strip() for a in account_numbers if a.strip()))
        if not cleaned:
            return Result.ok({})

        all_conns = await self._connections.list_connections()
        erp_rest_conns = [
            c
            for c in all_conns
            if c.status is ConnectionStatus.ACTIVE
            and c.category == ConnectionCategory.ERP.value
            and c.protocol is ConnectionProtocol.REST
        ]
        role_explicit = [
            c
            for c in erp_rest_conns
            if str(c.public_config_json.get("role") or "").strip().lower() == "cis"
        ]
        cis_conn: ConnectionSpec | None = None
        if len(role_explicit) == 1:
            cis_conn = role_explicit[0]
        elif len(role_explicit) > 1:
            return Result.fail(
                ValidationError(
                    code="AMBIGUOUS_CIS_CONNECTION",
                    message="Multiple active REST ERP connections carry public_config_json.role='cis'.",
                    remediation_hint="Set public_config_json.role = 'cis' on exactly one authoritative CIS connection.",
                )
            )
        else:
            cis_heuristic = [
                c
                for c in erp_rest_conns
                if any(
                    tok in c.slug.lower() or tok in c.vendor.lower()
                    for tok in ("cis", "isu", "billing")
                )
            ]
            if len(cis_heuristic) == 1:
                cis_conn = cis_heuristic[0]
            elif len(cis_heuristic) == 0 and len(erp_rest_conns) == 1:
                cis_conn = erp_rest_conns[0]
            elif len(cis_heuristic) > 1 or len(erp_rest_conns) > 1:
                return Result.fail(
                    ValidationError(
                        code="AMBIGUOUS_CIS_CONNECTION",
                        message="Multiple active REST ERP/CIS connections found; cannot disambiguate live billing source.",
                        remediation_hint="Set public_config_json.role = 'cis' on the authoritative CIS billing connection.",
                    )
                )
        if cis_conn is None:
            return Result.fail(
                TransientError(
                    code="CIS_CONNECTION_UNAVAILABLE",
                    message="No active REST CIS/Billing connection configured for live payment recheck.",
                    remediation_hint="Configure an active CIS REST connection (e.g. SAP IS-U).",
                )
            )
        auth_res = await resolve_connection_auth(
            connection_id=cis_conn.id,
            auth_type=cis_conn.auth_type,
            secret_ref=cis_conn.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            return Result.fail(auth_res.unwrap_err())
        resolved_auth = auth_res.unwrap()

        endpoint_url = _resolve_cis_billing_endpoint(cis_conn.endpoint_url)
        headers: dict[str, str] = {
            **resolved_auth.headers,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Correlation-Id": _sanitize_header_value(correlation_id),
        }
        snapshots: dict[str, MeterBillingStatusSnapshot] = {}
        for offset in range(0, len(cleaned), _CIS_BILLING_CHUNK_SIZE):
            acct_chunk = cleaned[offset : offset + _CIS_BILLING_CHUNK_SIZE]
            body = _encode_json_bytes({"account_numbers": list(acct_chunk)})
            resp_res = await self._http.request(
                "POST",
                endpoint_url,
                headers=headers,
                content=body,
            )
            if resp_res.is_err:
                return Result.fail(resp_res.unwrap_err())
            snap = resp_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                failure = build_http_status_failure(
                    error_code_prefix="CIS_BILLING",
                    target_label=f"CIS {cis_conn.slug}",
                    snapshot=snap,
                    resp_json=resp_json,
                )
                return Result.fail(failure.error)

            raw_accounts = resp_json.get("accounts")
            if not isinstance(raw_accounts, list):
                return Result.fail(
                    TransientError(
                        code="CIS_BILLING_INVALID_RESPONSE",
                        message="CIS billing-status response is missing 'accounts' list.",
                        remediation_hint="Verify CIS /accounts/billing-status JSON contract.",
                    )
                )
            for item in raw_accounts:
                if not isinstance(item, dict):
                    continue
                raw_acct = item.get("account_number")
                if not isinstance(raw_acct, str) or not raw_acct.strip():
                    continue
                acct = raw_acct.strip()
                is_paid = _strict_cis_bool(item, "is_paid_in_full")
                is_life = _strict_cis_bool(item, "is_life_support")
                is_crit = _strict_cis_bool(item, "is_critical_infrastructure")
                has_dispute = _strict_cis_bool(item, "has_active_dispute_or_payment_plan")
                if is_paid is None or is_life is None or is_crit is None or has_dispute is None:
                    return Result.fail(
                        TransientError(
                            code="CIS_BILLING_INVALID_RESPONSE",
                            message=(
                                f"CIS billing-status returned non-boolean flag for account '{acct}'."
                            ),
                            remediation_hint="Ensure CIS /accounts/billing-status returns JSON booleans.",
                        )
                    )
                snapshots[acct] = MeterBillingStatusSnapshot(
                    account_number=acct,
                    is_paid_in_full=is_paid,
                    is_life_support=is_life,
                    is_critical_infrastructure=is_crit,
                    has_active_dispute_or_payment_plan=has_dispute,
                    live_check_succeeded=True,
                )
        return Result.ok(snapshots)


class MdmCommandCallbackAdapter(MdmCommandCallbackPort):
    """Idempotent MDM callback publisher supporting REST Webhook and Kafka via DeliveryLedger."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        kafka_publisher: CommandMessagePublisherPort | None = None,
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

    def _build_mdm_payload_parts(
        self,
        *,
        batch: DeviceCommandBatch,
        commands: tuple[DeviceCommand, ...],
        event_kind: str,
        correlation_id: str,
    ) -> list[tuple[JsonDict, bytes, int]]:
        serialized_cmds: list[JsonValue] = [_serialize_command_for_mdm(c) for c in commands]
        base_envelope: JsonDict = {
            "event_kind": event_kind,
            "batch_id": batch.id,
            "external_batch_id": batch.external_batch_id,
            "source_system": batch.source_system,
            "command_type": batch.command_type.value,
            "response_mode": batch.response_mode.value,
            "status": batch.status.value,
            "total_count": batch.total_count,
            "succeeded_count": batch.succeeded_count,
            "failed_count": batch.failed_count,
            "skipped_count": batch.skipped_count,
            "blocked_count": batch.blocked_count,
            "expired_count": batch.expired_count,
            "cancelled_count": batch.cancelled_count,
            "correlation_id": correlation_id,
        }
        full_dict: JsonDict = {**base_envelope, "commands": serialized_cmds}
        full_bytes = _encode_json_bytes(full_dict)
        if len(full_bytes) <= _MDM_CALLBACK_MAX_BYTES or len(serialized_cmds) <= 1:
            return [(full_dict, full_bytes, max(1, len(serialized_cmds)))]

        chunks: list[list[JsonValue]] = []
        current: list[JsonValue] = []
        base_overhead = len(_encode_json_bytes({**base_envelope, "commands": []})) + 64
        current_size = base_overhead
        for item in serialized_cmds:
            item_size = (
                len(json.dumps(item, separators=(",", ":"), sort_keys=True).encode("utf-8")) + 1
            )
            if current and current_size + item_size > _MDM_CALLBACK_MAX_BYTES:
                chunks.append(current)
                current = [item]
                current_size = base_overhead + item_size
            else:
                current.append(item)
                current_size += item_size
        if current:
            chunks.append(current)

        total_parts = len(chunks)
        parts: list[tuple[JsonDict, bytes, int]] = []
        for idx, chunk_cmds in enumerate(chunks, start=1):
            part_dict: JsonDict = {
                **base_envelope,
                "part_index": idx,
                "part_count": total_parts,
                "commands": chunk_cmds,
            }
            parts.append((part_dict, _encode_json_bytes(part_dict), len(chunk_cmds)))
        return parts

    async def deliver_command_callback(
        self,
        *,
        batch: DeviceCommandBatch,
        commands: tuple[DeviceCommand, ...],
        event_kind: str,
        idempotency_key: str,
        correlation_id: str,
    ) -> Result[DeliveryReceipt, DomainError]:
        parts = self._build_mdm_payload_parts(
            batch=batch,
            commands=commands,
            event_kind=event_kind,
            correlation_id=correlation_id,
        )

        all_conns = await self._connections.list_connections()
        source_slug = batch.source_system.strip().lower()

        if batch.callback_transport is CommandTransport.KAFKA:
            if self._kafka is None:
                return Result.fail(
                    TransientError(
                        code="KAFKA_MDM_CALLBACK_UNAVAILABLE",
                        message="Kafka publisher is not configured for MDM command callbacks.",
                        remediation_hint="Wire MessagePublisherPort on worker dependencies.",
                    )
                )
            all_mdm_kafka = [
                c
                for c in all_conns
                if c.category == ConnectionCategory.MDM.value
                and c.protocol is ConnectionProtocol.KAFKA
            ]
            active_mdm_kafka = [c for c in all_mdm_kafka if c.status is ConnectionStatus.ACTIVE]
            slug_match = next((c for c in all_mdm_kafka if c.slug == source_slug), None)
            mdm_kafka_conn: ConnectionSpec | None = None
            if slug_match is not None:
                if slug_match.status is not ConnectionStatus.ACTIVE:
                    return Result.fail(
                        ValidationError(
                            code="BROKER_CONNECTION_INACTIVE",
                            message=(
                                f"MDM Kafka connection '{slug_match.slug}' is not ACTIVE "
                                f"(status={slug_match.status.value})."
                            ),
                            remediation_hint=(
                                "Re-activate the MDM Kafka connection before delivering callbacks."
                            ),
                        )
                    )
                mdm_kafka_conn = slug_match
            elif len(active_mdm_kafka) == 1:
                sole_mdm = active_mdm_kafka[0]
                if (
                    source_slug
                    and sole_mdm.slug != source_slug
                    and sole_mdm.vendor.strip().lower() != source_slug
                ):
                    return Result.fail(
                        ValidationError(
                            code="MDM_KAFKA_CONNECTION_MISMATCH",
                            message=(
                                f"Batch source_system '{source_slug}' does not match active MDM "
                                f"Kafka connection '{sole_mdm.slug}' (vendor='{sole_mdm.vendor}')."
                            ),
                            remediation_hint=(
                                "Configure a dedicated active MDM Kafka connection matching "
                                "source_system before delivering callbacks."
                            ),
                        )
                    )
                mdm_kafka_conn = sole_mdm
            elif len(active_mdm_kafka) > 1:
                return Result.fail(
                    ValidationError(
                        code="AMBIGUOUS_MDM_KAFKA_CONNECTION",
                        message=(
                            "Multiple active MDM Kafka connections exist and none matched "
                            f"source_system '{source_slug}'."
                        ),
                        remediation_hint=(
                            "Match batch source_system to an explicit MDM Kafka connection slug."
                        ),
                    )
                )
            elif all_mdm_kafka:
                return Result.fail(
                    ValidationError(
                        code="BROKER_CONNECTION_INACTIVE",
                        message=(
                            "Configured MDM Kafka connection(s) are inactive; refusing silent "
                            "fallback to the internal cell bus."
                        ),
                        remediation_hint=(
                            "Re-activate an MDM Kafka connection to resume callback delivery."
                        ),
                    )
                )

            allowed_topics: set[str] = {_DEFAULT_MDM_CALLBACK_TOPIC}
            default_topic = _DEFAULT_MDM_CALLBACK_TOPIC
            if mdm_kafka_conn is not None:
                cfg_topic = mdm_kafka_conn.public_config_json.get("callback_topic")
                if isinstance(cfg_topic, str) and cfg_topic.strip():
                    default_topic = cfg_topic.strip()
                    allowed_topics.add(default_topic)
                extra_topics = mdm_kafka_conn.public_config_json.get("allowed_callback_topics")
                if isinstance(extra_topics, list):
                    allowed_topics.update(
                        t.strip() for t in extra_topics if isinstance(t, str) and t.strip()
                    )
            topic = (batch.callback_target or "").strip() or default_topic
            if "://" in topic or topic not in allowed_topics:
                return Result.fail(
                    ValidationError(
                        code="MDM_CALLBACK_TOPIC_NOT_ALLOWED",
                        message=(
                            f"Kafka callback topic '{topic}' is not allowlisted for MDM callbacks."
                        ),
                        remediation_hint=(
                            "Use the registered MDM callback_topic or allowlist it on the MDM connection."
                        ),
                    )
                )
            kafka_pub = self._kafka
            last_receipt: DeliveryReceipt | None = None
            for idx, (part_dict, part_bytes, part_count) in enumerate(parts, start=1):
                part_idem = idempotency_key if len(parts) == 1 else f"{idempotency_key}:part:{idx}"

                async def _send_kafka(
                    pb: bytes = part_bytes,
                ) -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
                    pub_res = await kafka_pub.publish_json(
                        topic=topic,
                        key=batch.external_batch_id,
                        payload_bytes=pb,
                        correlation_id=correlation_id,
                        headers={"event_kind": event_kind, "batch_id": batch.id},
                        event_type=f"mdm.command.{event_kind.lower()}",
                        connection=mdm_kafka_conn,
                    )
                    if pub_res.is_err:
                        err = pub_res.unwrap_err()
                        return Result.fail(
                            DeliveryTransportFailure(
                                error=err,
                                is_retryable=is_retryable_transport_error(err),
                            )
                        )
                    ack = pub_res.unwrap()
                    return Result.ok(
                        DeliveryTransportOutcome(
                            external_ack_id=ack or f"mdm_cb:{batch.id}",
                            response_payload_json={"topic": topic, "message_id": ack},
                        )
                    )

                part_res = await self._delivery.execute(
                    DeliveryExecutionRequest(
                        idempotency_key=part_idem,
                        target_system=batch.source_system,
                        transport=DeliveryTransport.KAFKA,
                        source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
                        source_ref_id=batch.id,
                        record_count=part_count,
                        payload_bytes=part_bytes,
                        correlation_id=correlation_id,
                        request_payload_json=part_dict,
                        payload_extension="json",
                    ),
                    _send_kafka,
                )
                if part_res.is_err:
                    return Result.fail(part_res.unwrap_err())
                last_receipt = part_res.unwrap()
            if last_receipt is None:
                return Result.fail(
                    ValidationError(
                        code="EMPTY_CALLBACK_PARTS",
                        message="No Kafka callback parts were generated for MDM batch delivery.",
                        remediation_hint="Ensure callback chunking produces at least one part.",
                    )
                )
            return Result.ok(last_receipt)

        # REST / WEBHOOK callback — strictly MDM category only (prevents cross-system credential exfiltration)
        active_mdm_http_conns = [
            c
            for c in all_conns
            if c.status is ConnectionStatus.ACTIVE
            and c.category == ConnectionCategory.MDM.value
            and c.protocol in (ConnectionProtocol.REST, ConnectionProtocol.WEBHOOK)
        ]
        mdm_conn = next((c for c in active_mdm_http_conns if c.slug == source_slug), None)
        if mdm_conn is None and len(active_mdm_http_conns) == 1:
            mdm_conn = active_mdm_http_conns[0]

        callback_url = (batch.callback_target or "").strip()
        if not callback_url and mdm_conn is not None:
            callback_url = f"{mdm_conn.endpoint_url.rstrip('/')}/command-callbacks"
        if not callback_url:
            return Result.fail(
                NotFoundError(
                    code="MDM_CALLBACK_TARGET_NOT_FOUND",
                    message=(
                        f"No callback_target URL or active MDM connection found for batch "
                        f"'{batch.id}' (source_system='{batch.source_system}')."
                    ),
                    remediation_hint=(
                        "Provide callback_target in the command request or configure an active MDM connection."
                    ),
                )
            )
        target_origin = _normalized_origin(callback_url)
        if target_origin is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_MDM_CALLBACK_URL",
                    message=f"Invalid MDM callback_target URL '{callback_url}'.",
                    remediation_hint="Provide an http(s) callback URL matching the registered MDM connection.",
                )
            )
        if mdm_conn is not None:
            allowed_origins: set[tuple[str, str, int]] = set()
            conn_origin = _normalized_origin(mdm_conn.endpoint_url)
            if conn_origin is not None:
                allowed_origins.add(conn_origin)
            raw_extra = mdm_conn.public_config_json.get("allowed_callback_origins")
            if isinstance(raw_extra, list):
                for raw_item in raw_extra:
                    if isinstance(raw_item, str):
                        extra_origin = _normalized_origin(raw_item)
                        if extra_origin is not None:
                            allowed_origins.add(extra_origin)
            if target_origin not in allowed_origins:
                return Result.fail(
                    ValidationError(
                        code="MDM_CALLBACK_ORIGIN_MISMATCH",
                        message=(
                            f"Callback URL origin '{target_origin[0]}://{target_origin[1]}:{target_origin[2]}' "
                            f"does not match registered MDM connection '{mdm_conn.slug}'."
                        ),
                        remediation_hint=(
                            "Use the MDM connection's configured endpoint origin or whitelist it in "
                            "public_config_json.allowed_callback_origins."
                        ),
                    )
                )
        elif batch.callback_target:
            return Result.fail(
                ValidationError(
                    code="MDM_CALLBACK_ORIGIN_MISMATCH",
                    message=(
                        f"Cannot send callback to untrusted URL '{callback_url}' without a matching "
                        f"active MDM connection for source_system '{batch.source_system}'."
                    ),
                    remediation_hint="Register an active MDM connection matching the callback URL origin.",
                )
            )

        auth_headers: dict[str, str] = {}
        if mdm_conn is not None:
            auth_res = await resolve_connection_auth(
                connection_id=mdm_conn.id,
                auth_type=mdm_conn.auth_type,
                secret_ref=mdm_conn.secret_ref,
                secret_provider=self._secrets,
                oauth2_token_manager=self._oauth2_tokens,
                mtls_configured=self._mtls_configured,
            )
            if auth_res.is_err:
                return Result.fail(auth_res.unwrap_err())
            auth_headers = dict(auth_res.unwrap().headers)

        logger.info(
            "mdm_command_callback_delivering",
            batch_id=batch.id,
            source_system=batch.source_system,
            event_kind=event_kind,
            command_count=len(commands),
            part_count=len(parts),
            callback_transport=batch.callback_transport.value,
            correlation_id=scrub_string_value(correlation_id),
        )
        last_http_receipt: DeliveryReceipt | None = None
        for idx, (part_dict, part_bytes, part_count) in enumerate(parts, start=1):
            part_idem = idempotency_key if len(parts) == 1 else f"{idempotency_key}:part:{idx}"
            headers: dict[str, str] = {
                **auth_headers,
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Idempotency-Key": part_idem,
                "X-Correlation-Id": _sanitize_header_value(correlation_id),
                "X-Event-Type": f"mdm.command.{event_kind.lower()}",
            }

            async def _send_http(
                pb: bytes = part_bytes,
                hdrs: dict[str, str] = headers,
            ) -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
                resp_res = await self._http.request(
                    "POST",
                    callback_url,
                    headers=hdrs,
                    content=pb,
                )
                if resp_res.is_err:
                    err = resp_res.unwrap_err()
                    return Result.fail(
                        DeliveryTransportFailure(
                            error=err,
                            is_retryable=is_retryable_transport_error(err),
                        )
                    )
                snap = resp_res.unwrap()
                resp_json = try_parse_json_dict(snap.body_bytes)
                if not is_success_http_status(snap.status_code):
                    failure = build_http_status_failure(
                        error_code_prefix="MDM_CALLBACK",
                        target_label=f"MDM {batch.source_system}",
                        snapshot=snap,
                        resp_json=resp_json,
                    )
                    return Result.fail(to_delivery_failure(failure))
                return Result.ok(
                    DeliveryTransportOutcome(
                        http_status_code=snap.status_code,
                        external_ack_id=extract_ack_id(resp_json, fallback=f"mdm_cb:{batch.id}"),
                        response_payload_json=resp_json,
                    )
                )

            part_res = await self._delivery.execute(
                DeliveryExecutionRequest(
                    idempotency_key=part_idem,
                    target_system=batch.source_system,
                    transport=DeliveryTransport.REST,
                    source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
                    source_ref_id=batch.id,
                    record_count=part_count,
                    payload_bytes=part_bytes,
                    correlation_id=correlation_id,
                    request_payload_json=part_dict,
                    payload_extension="json",
                ),
                _send_http,
            )
            if part_res.is_err:
                return Result.fail(part_res.unwrap_err())
            last_http_receipt = part_res.unwrap()
        if last_http_receipt is None:
            return Result.fail(
                ValidationError(
                    code="EMPTY_CALLBACK_PARTS",
                    message="No HTTP callback parts were generated for MDM batch delivery.",
                    remediation_hint="Ensure callback chunking produces at least one part.",
                )
            )
        return Result.ok(last_http_receipt)


__all__ = [
    "ConnectionRoutedHesCommandAdapter",
    "KafkaHesDeviceCommandAdapter",
    "MdmCommandCallbackAdapter",
    "RestCisBillingAdapter",
    "RestHesDeviceCommandAdapter",
]
