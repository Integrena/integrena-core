"""REST HES remote disconnect dispatcher supporting Sync (200) and Async (202) vendors."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from urllib.parse import quote

from connections import (
    ConnectionSecretLookupPort,
    ConnectionSpec,
    resolve_connection_auth,
)
from delivery_ledger import DeliveryExecutorPort, DeliveryReceipt
from energy.entities.models import (
    CommandTransport,
    DeviceCommand,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)
from energy.logic.rules import classify_hes_terminal_outcome
from energy.workflows.gateways.enterprise.disconnect_commands._shared import (
    encode_json_bytes,
    execute_http_ledger_delivery,
    sanitize_header_value,
    utc_now,
)
from energy.workflows.gateways.ports.outbound import (
    HesCommandCancelResult,
    HesCommandDispatchResult,
)
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import extract_ack_id
from seedwork import DomainError, JsonDict, Result


def _extract_hes_terminal_outcome(
    resp_json: JsonDict,
) -> tuple[DeviceCommandStatus, DisconnectReasonCode, str]:
    raw_status = str(resp_json.get("status") or "")
    raw_reason = str(resp_json.get("reason_code") or resp_json.get("error_code") or "")
    detail = str(
        resp_json.get("detail") or resp_json.get("message") or resp_json.get("outcome_detail") or ""
    )
    return classify_hes_terminal_outcome(
        raw_status=raw_status,
        raw_reason=raw_reason,
        detail=detail,
        default_success_detail="HES confirmed synchronous meter disconnect.",
        missing_status_detail=(
            "HES synchronous response omitted required 'status' field (fail-closed)."
        ),
        failure_prefix="HES returned synchronous failure status",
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
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._http = http_client
        self._delivery = delivery_executor
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured
        self._clock = clock

    async def _execute_rest_delivery(
        self,
        *,
        connection: ConnectionSpec,
        endpoint_url: str,
        idempotency_key: str,
        target_system: str,
        batch_id: str,
        correlation_id: str,
        payload_dict: JsonDict,
        error_code_prefix: str,
        target_label: str,
        extract_ack: Callable[[JsonDict], str],
    ) -> Result[DeliveryReceipt, DomainError]:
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

        payload_bytes = encode_json_bytes(payload_dict)
        headers: dict[str, str] = {
            **resolved_auth.headers,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": idempotency_key,
            "X-Correlation-Id": sanitize_header_value(correlation_id),
        }
        return await execute_http_ledger_delivery(
            http_client=self._http,
            delivery_executor=self._delivery,
            endpoint_url=endpoint_url,
            headers=headers,
            idempotency_key=idempotency_key,
            target_system=target_system,
            batch_id=batch_id,
            record_count=1,
            payload_dict=payload_dict,
            payload_bytes=payload_bytes,
            correlation_id=correlation_id,
            error_code_prefix=error_code_prefix,
            target_label=target_label,
            extract_ack=extract_ack,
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
        clean_vendor = hes_vendor.strip().lower()
        endpoint_url = _resolve_hes_command_endpoint(connection.endpoint_url)
        idempotency_key = f"hes_cmd:{clean_vendor}:{command.id}"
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
        exec_res = await self._execute_rest_delivery(
            connection=connection,
            endpoint_url=endpoint_url,
            idempotency_key=idempotency_key,
            target_system=clean_vendor,
            batch_id=batch_id,
            correlation_id=correlation_id,
            payload_dict=payload_dict,
            error_code_prefix="HES_CMD",
            target_label=f"HES {hes_vendor}",
            extract_ack=lambda body: _extract_hes_command_ack_id(body, fallback=command.id),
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
                hes_vendor=clean_vendor,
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
        exec_res = await self._execute_rest_delivery(
            connection=connection,
            endpoint_url=cancel_url,
            idempotency_key=idempotency_key,
            target_system=hes_vendor,
            batch_id=batch_id,
            correlation_id=correlation_id,
            payload_dict=payload_dict,
            error_code_prefix="HES_CANCEL",
            target_label=f"HES {hes_vendor} cancel",
            extract_ack=lambda body: extract_ack_id(body, fallback=f"cancel:{hes_cmd_id}"),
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
