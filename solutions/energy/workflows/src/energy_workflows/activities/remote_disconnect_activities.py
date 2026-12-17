"""Dependency-injected Temporal activities for Credit-Driven Remote Meter Disconnection."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import NoReturn
from zoneinfo import ZoneInfo

import structlog
from temporalio import activity

from audit import RawEventAuditRepositoryPort, RawEventStatus
from energy_canonical import (
    CalendarEventKind,
    CommandResponseMode,
    CommandTransport,
    Consumer,
    ConsumerRepositoryPort,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectPolicy,
    DisconnectPolicyRepositoryPort,
    DisconnectReasonCode,
    HesDispatchMode,
    MeterAssetRepositoryPort,
    MeterBillingStatusSnapshot,
    MeterEligibilityContext,
    MeterEventCategory,
    MeterEventRepositoryPort,
    MeterHesBinding,
    MeterHesBindingRepositoryPort,
    ServicePointRepositoryPort,
    WindowDecisionKind,
    evaluate_meter_eligibility,
    evaluate_window_policy,
)
from energy_connectors.ports import (
    CisBillingPort,
    HesDeviceCommandPort,
    MdmCommandCallbackPort,
)
from energy_workflows.contracts import (
    ACTIVITY_DISPATCH_HES_CHUNK,
    ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
    ACTIVITY_FINALIZE_DISCONNECT_BATCH,
    ACTIVITY_INIT_DISCONNECT_BATCH,
    ACTIVITY_PLAN_DISCONNECT_DISPATCH,
    ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
    DEFAULT_HES_DISPATCH_CHUNK_SIZE,
    DispatchHesChunkRequestDto,
    DispatchHesChunkResultDto,
    EvaluateBatchWindowRequestDto,
    EvaluateBatchWindowResultDto,
    FinalizationReason,
    FinalizeDisconnectBatchRequestDto,
    FinalizeDisconnectBatchResultDto,
    HesCommandResultSignal,
    HesDispatchGroupDto,
    InitializeBatchRequestDto,
    InitializeBatchResultDto,
    PlanDispatchRequestDto,
    PlanDispatchResultDto,
    ProcessSignalsBatchRequestDto,
    ProcessSignalsBatchResultDto,
)
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    NotFoundError,
    RateLimitedError,
    Result,
    TransientError,
    ValidationError,
)
from storage.ports import ObjectStoragePort
from temporal import (
    ActivityQueueTarget,
    WorkflowTaskQueue,
    activity_tier,
    raise_temporal_for_domain_error,
    raise_temporal_retryable_error,
)

logger = structlog.get_logger(__name__)

_MORATORIUM_KINDS: frozenset[CalendarEventKind] = frozenset(
    {CalendarEventKind.WEATHER_MORATORIUM, CalendarEventKind.UTILITY_BLACKOUT}
)
_BATCH_PAGE_SIZE = 5000
_FINALIZE_FLUSH_CHUNK_SIZE = 200
_DELIVERY_ALREADY_IN_FLIGHT_CODE = "DELIVERY_ALREADY_IN_FLIGHT"
_DELIVERY_STALE_IN_FLIGHT_CODE = "DELIVERY_STALE_IN_FLIGHT_REQUIRES_RECONCILIATION"


class MdmCallbackEventKind(StrEnum):
    """Canonical outbound MDM callback event kinds emitted by remote disconnect activities."""

    COMMAND_RESULT = "COMMAND_RESULT"
    BATCH_COMPLETED = "BATCH_COMPLETED"
    AGGREGATED_FINAL = "AGGREGATED_FINAL"


@dataclass
class _BatchCommandIndex:
    """In-memory O(1) lookup index lazily populated at most once per signal micro-batch."""

    by_id: dict[str, DeviceCommand]
    by_serial: dict[str, list[str]]
    by_hes_cmd: dict[str, str]
    by_ext_cmd: dict[str, str]

    @classmethod
    def from_commands(cls, commands: Sequence[DeviceCommand]) -> _BatchCommandIndex:
        by_id: dict[str, DeviceCommand] = {}
        by_serial: dict[str, list[str]] = {}
        by_hes_cmd: dict[str, str] = {}
        by_ext_cmd: dict[str, str] = {}
        for cmd in commands:
            by_id[cmd.id] = cmd
            by_serial.setdefault(cmd.meter_serial, []).append(cmd.id)
            if cmd.hes_command_id:
                by_hes_cmd.setdefault(cmd.hes_command_id, cmd.id)
            if cmd.external_command_id:
                by_ext_cmd.setdefault(cmd.external_command_id, cmd.id)
        return cls(
            by_id=by_id,
            by_serial=by_serial,
            by_hes_cmd=by_hes_cmd,
            by_ext_cmd=by_ext_cmd,
        )

    def update(self, cmd: DeviceCommand) -> None:
        self.by_id[cmd.id] = cmd


def _is_retryable_delivery_error(err: DomainError) -> bool:
    return (
        isinstance(err, (TransientError, RateLimitedError))
        or bool(err.retryable)
        or err.code == _DELIVERY_ALREADY_IN_FLIGHT_CODE
    )


def _raise_for_retryable_delivery_error(err: DomainError) -> NoReturn:
    if err.code == _DELIVERY_ALREADY_IN_FLIGHT_CODE:
        raise_temporal_retryable_error(code=err.code, message=err.message)
    raise_temporal_for_domain_error(err)


def _ensure_utc(value: datetime | None) -> datetime:
    if value is None:
        return datetime.now(UTC)
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _parse_optional_iso_utc(raw: object) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    normalized = raw.strip()
    if normalized.endswith("Z"):
        normalized = f"{normalized[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _parse_command_transport(raw: object, default: CommandTransport) -> CommandTransport:
    if isinstance(raw, str) and raw.strip():
        try:
            return CommandTransport(raw.strip().upper())
        except ValueError:
            return default
    return default


def _parse_response_mode(raw: object) -> CommandResponseMode:
    if isinstance(raw, str) and raw.strip():
        try:
            return CommandResponseMode(raw.strip().upper())
        except ValueError:
            return CommandResponseMode.AGGREGATED_FINAL
    return CommandResponseMode.AGGREGATED_FINAL


def _parse_command_type(raw: object) -> DeviceCommandType:
    if isinstance(raw, str) and raw.strip():
        try:
            return DeviceCommandType(raw.strip().upper())
        except ValueError:
            return DeviceCommandType.REMOTE_DISCONNECT
    return DeviceCommandType.REMOTE_DISCONNECT


def _parse_hes_callback_outcome(
    payload: JsonDict,
    signal: HesCommandResultSignal,
) -> tuple[DeviceCommandStatus, DisconnectReasonCode, str]:
    raw_status = (
        str(signal.status or payload.get("status") or payload.get("outcome") or "").strip().upper()
    )
    raw_reason = (
        str(signal.reason_code or payload.get("reason_code") or payload.get("error_code") or "")
        .strip()
        .upper()
    )
    detail = str(
        signal.detail
        or payload.get("detail")
        or payload.get("message")
        or payload.get("outcome_detail")
        or ""
    ).strip()

    if raw_status in ("SUCCEEDED", "SUCCESS", "DISCONNECTED", "COMPLETED", "OK"):
        return (
            DeviceCommandStatus.SUCCEEDED,
            DisconnectReasonCode.HES_DISCONNECTED,
            detail or "HES confirmed asynchronous meter disconnection.",
        )

    mapped_reason = DisconnectReasonCode.FAILED_COMM_ERROR
    if raw_reason:
        try:
            mapped_reason = DisconnectReasonCode(raw_reason)
        except ValueError:
            if (
                "NO_RELAY" in raw_reason
                or "NO_DISCONNECT" in raw_reason
                or "UNSUPPORTED" in raw_reason
            ):
                mapped_reason = DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY
            elif "RELAY" in raw_reason:
                mapped_reason = DisconnectReasonCode.FAILED_RELAY_FAULT

    if not raw_status:
        return (
            DeviceCommandStatus.FAILED,
            mapped_reason,
            detail or "HES callback omitted required 'status' field (fail-closed).",
        )

    return (
        DeviceCommandStatus.FAILED,
        mapped_reason,
        detail or f"HES reported failure status '{raw_status}'.",
    )


def _heartbeat_if_active(detail: object) -> None:
    if activity.in_activity():
        activity.heartbeat(detail)


class RemoteDisconnectActivities:
    """Dependency-injected Temporal activity handler for Credit-Driven Remote Disconnection."""

    def __init__(
        self,
        *,
        policy_repo: DisconnectPolicyRepositoryPort,
        command_repo: DeviceCommandRepositoryPort,
        raw_event_repo: RawEventAuditRepositoryPort,
        object_storage: ObjectStoragePort,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_hes_binding_repo: MeterHesBindingRepositoryPort,
        service_point_repo: ServicePointRepositoryPort,
        consumer_repo: ConsumerRepositoryPort,
        meter_event_repo: MeterEventRepositoryPort,
        hes_command_port: HesDeviceCommandPort,
        cis_billing_port: CisBillingPort,
        mdm_callback_port: MdmCommandCallbackPort,
    ) -> None:
        self._policy_repo = policy_repo
        self._command_repo = command_repo
        self._raw_event_repo = raw_event_repo
        self._object_storage = object_storage
        self._meter_asset_repo = meter_asset_repo
        self._meter_hes_binding_repo = meter_hes_binding_repo
        self._service_point_repo = service_point_repo
        self._consumer_repo = consumer_repo
        self._meter_event_repo = meter_event_repo
        self._hes_command_port = hes_command_port
        self._cis_billing_port = cis_billing_port
        self._mdm_callback_port = mdm_callback_port

    async def _load_active_policy(self, policy_key: str) -> DisconnectPolicy:
        clean_key = policy_key.strip().lower()
        existing = await self._policy_repo.get_policy(clean_key)
        if existing is None:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="DISCONNECT_POLICY_NOT_FOUND_OR_INACTIVE",
                    message=(
                        f"Active remote disconnect policy '{clean_key}' was not found or has "
                        "been deactivated."
                    ),
                    remediation_hint=(
                        "Create or re-activate the policy in Workflows -> Policies before "
                        "retrying this batch."
                    ),
                )
            )
        return existing

    async def _load_all_batch_commands(self, batch_id: str) -> list[DeviceCommand]:
        collected: list[DeviceCommand] = []
        offset = 0
        while True:
            page = await self._command_repo.list_commands_by_batch(
                batch_id,
                limit=_BATCH_PAGE_SIZE,
                offset=offset,
            )
            collected.extend(page)
            if len(page) < _BATCH_PAGE_SIZE:
                break
            offset += len(page)
        return collected

    async def _load_raw_event_json(
        self,
        *,
        raw_event_id: str,
        bronze_uri: str | None,
    ) -> Result[JsonDict, DomainError]:
        resolved_uri = bronze_uri
        if raw_event_id.strip():
            raw_event = await self._raw_event_repo.get_by_id(raw_event_id)
            if raw_event is not None:
                if raw_event.request_payload_json is not None:
                    return Result.ok(dict(raw_event.request_payload_json))
                if raw_event.bronze_uri:
                    resolved_uri = raw_event.bronze_uri
            elif not resolved_uri:
                return Result.fail(
                    NotFoundError(
                        code="RAW_EVENT_NOT_FOUND",
                        message=f"RawEventAudit '{raw_event_id}' was not found.",
                        remediation_hint="Ensure inbound event is persisted prior to workflow dispatch.",
                    )
                )

        if not resolved_uri:
            return Result.fail(
                ValidationError(
                    code="MISSING_RAW_EVENT_PAYLOAD",
                    message="Neither inline request_payload_json nor bronze_uri is available.",
                    remediation_hint="Provide a persisted raw_event_id or bronze_uri Claim-Check.",
                )
            )
        bytes_res = await self._object_storage.get_bytes(resolved_uri)
        if bytes_res.is_err:
            return Result.fail(bytes_res.unwrap_err())
        try:
            parsed: object = json.loads(bytes_res.unwrap().decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_RAW_EVENT_JSON",
                    message=f"Inbound payload at '{resolved_uri}' is not valid JSON: {exc}",
                    remediation_hint="Inspect the raw Bronze object for malformed JSON.",
                )
            )
        if not isinstance(parsed, dict):
            return Result.fail(
                ValidationError(
                    code="INVALID_RAW_EVENT_SHAPE",
                    message="Inbound command payload root must be a JSON object.",
                    remediation_hint="Send a JSON object containing command batch fields.",
                )
            )
        return Result.ok({str(k): v for k, v in parsed.items()})

    async def _mark_raw_event_normalized(self, raw_event_id: str | None, now_utc: datetime) -> None:
        if not raw_event_id or not raw_event_id.strip():
            return
        raw_event = await self._raw_event_repo.get_by_id(raw_event_id)
        if raw_event is None or raw_event.status is RawEventStatus.NORMALIZED:
            return
        processed_at = max(now_utc, raw_event.received_at_utc)
        norm_res = raw_event.mark_normalized(processed_at_utc=processed_at)
        if norm_res.is_ok:
            save_res = await self._raw_event_repo.save(norm_res.unwrap())
            if save_res.is_err:
                logger.error(
                    "disconnect_raw_event_normalize_save_failed",
                    raw_event_id=raw_event_id,
                    error=save_res.unwrap_err().message,
                )

    async def _deliver_streaming_command_callback(
        self,
        *,
        batch: DeviceCommandBatch,
        cmd: DeviceCommand,
        correlation_id: str,
    ) -> DeviceCommand:
        if batch.response_mode is not CommandResponseMode.STREAMING:
            return cmd
        if cmd.mdm_callback_delivery_id is not None:
            return cmd
        cb_res = await self._mdm_callback_port.deliver_command_callback(
            batch=batch,
            commands=(cmd,),
            event_kind=MdmCallbackEventKind.COMMAND_RESULT.value,
            idempotency_key=f"mdm-cb:{batch.id}:{cmd.id}",
            correlation_id=correlation_id,
        )
        if cb_res.is_err:
            err = cb_res.unwrap_err()
            if _is_retryable_delivery_error(err):
                _raise_for_retryable_delivery_error(err)
            logger.error(
                "disconnect_streaming_callback_failed",
                batch_id=batch.id,
                command_id=cmd.id,
                error_code=err.code,
                error=err.message,
            )
            return cmd
        receipt = cb_res.unwrap()
        updated = DeviceCommand(
            id=cmd.id,
            batch_id=cmd.batch_id,
            external_command_id=cmd.external_command_id,
            meter_serial=cmd.meter_serial,
            service_point_code=cmd.service_point_code,
            account_number=cmd.account_number,
            hes_vendor=cmd.hes_vendor,
            hes_connection_id=cmd.hes_connection_id,
            hes_transport=cmd.hes_transport,
            hes_device_id=cmd.hes_device_id,
            hes_command_id=cmd.hes_command_id,
            hes_dispatch_mode=cmd.hes_dispatch_mode,
            status=cmd.status,
            outcome_reason_code=cmd.outcome_reason_code,
            outcome_detail=cmd.outcome_detail,
            rule_evaluation_json=cmd.rule_evaluation_json,
            late_callback_json=cmd.late_callback_json,
            hes_delivery_ledger_id=cmd.hes_delivery_ledger_id,
            mdm_callback_delivery_id=receipt.delivery_ledger_id,
            dispatched_at_utc=cmd.dispatched_at_utc,
            expires_at_utc=cmd.expires_at_utc,
            completed_at_utc=cmd.completed_at_utc,
        )
        save_res = await self._command_repo.save_commands((updated,))
        if save_res.is_err:
            raise_temporal_for_domain_error(save_res.unwrap_err())
        if save_res.unwrap():
            return save_res.unwrap()[0]
        return updated

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_INIT_DISCONNECT_BATCH)
    async def initialize_disconnect_batch(
        self,
        req: InitializeBatchRequestDto,
    ) -> InitializeBatchResultDto:
        """Materialize a durable DeviceCommandBatch and per-meter DeviceCommands idempotently."""
        now_utc = _ensure_utc(req.now_utc)

        # Idempotent replay guard: check by Temporal workflow_id first.
        existing = await self._command_repo.get_batch_by_workflow_id(req.workflow_id)
        if existing is not None:
            return InitializeBatchResultDto(
                batch_id=existing.id,
                external_batch_id=existing.external_batch_id,
                total_count=existing.total_count,
                expires_at_utc=existing.expires_at_utc,
                policy_key=existing.policy_key,
                already_terminal=existing.is_terminal,
            )

        payload_res = await self._load_raw_event_json(
            raw_event_id=req.raw_event_id,
            bronze_uri=req.bronze_uri,
        )
        if payload_res.is_err:
            raise_temporal_for_domain_error(payload_res.unwrap_err())
        payload = payload_res.unwrap()

        raw_payload_policy_key = payload.get("policy_key")
        effective_policy_key = (
            raw_payload_policy_key.strip().lower()
            if isinstance(raw_payload_policy_key, str) and raw_payload_policy_key.strip()
            else req.policy_key.strip().lower()
        )
        policy = await self._load_active_policy(effective_policy_key)
        raw_event = (
            await self._raw_event_repo.get_by_id(req.raw_event_id)
            if req.raw_event_id.strip()
            else None
        )

        raw_ext_batch = payload.get("batch_id") or payload.get("external_batch_id")
        external_batch_id = (
            raw_ext_batch.strip()
            if isinstance(raw_ext_batch, str) and raw_ext_batch.strip()
            else req.correlation_id.strip() or req.workflow_id
        )
        raw_source = payload.get("source_system")
        source_system = (
            raw_source.strip().lower()
            if isinstance(raw_source, str) and raw_source.strip()
            else (
                raw_event.source_system.strip().lower()
                if raw_event is not None and raw_event.source_system.strip()
                else (req.endpoint_slug.strip().lower() or "oracle_mdm")
            )
        )

        existing_by_ext = await self._command_repo.get_batch_by_external_id(
            source_system=source_system,
            external_batch_id=external_batch_id,
        )
        if existing_by_ext is not None:
            if (
                existing_by_ext.temporal_workflow_id is not None
                and existing_by_ext.temporal_workflow_id != req.workflow_id
            ):
                raise_temporal_for_domain_error(
                    ConflictError(
                        code="DUPLICATE_EXTERNAL_BATCH_ACTIVE",
                        message=(
                            f"Batch '{external_batch_id}' for '{source_system}' is already owned "
                            f"by workflow '{existing_by_ext.temporal_workflow_id}'."
                        ),
                        remediation_hint=(
                            "Track or signal the existing workflow instead of starting a duplicate."
                        ),
                    )
                )
            return InitializeBatchResultDto(
                batch_id=existing_by_ext.id,
                external_batch_id=existing_by_ext.external_batch_id,
                total_count=existing_by_ext.total_count,
                expires_at_utc=existing_by_ext.expires_at_utc,
                policy_key=existing_by_ext.policy_key,
                already_terminal=existing_by_ext.is_terminal,
            )

        raw_items = payload.get("commands")
        if raw_items is None:
            raw_items = payload.get("meters")
        if not isinstance(raw_items, list) or not raw_items:
            raise_temporal_for_domain_error(
                ValidationError(
                    code="EMPTY_DISCONNECT_COMMANDS",
                    message="Inbound disconnect batch payload must include a non-empty 'commands' or 'meters' array.",
                    remediation_hint="Supply at least one meter entry with 'meter_serial'.",
                )
            )

        source_transport = _parse_command_transport(
            payload.get("source_transport") or req.source_transport,
            CommandTransport.WEBHOOK,
        )
        callback_transport = _parse_command_transport(
            payload.get("callback_transport"),
            source_transport,
        )
        raw_cb_target = (
            payload.get("callback_target")
            or payload.get("callback_url")
            or payload.get("callback_topic")
        )
        callback_target = (
            raw_cb_target.strip()
            if isinstance(raw_cb_target, str) and raw_cb_target.strip()
            else None
        )
        parsed_expires = _parse_optional_iso_utc(payload.get("expires_at_utc"))
        expires_at_utc = (
            parsed_expires
            if parsed_expires is not None and parsed_expires > now_utc
            else now_utc + timedelta(minutes=policy.default_command_ttl_minutes)
        )

        batch_res = DeviceCommandBatch.create(
            external_batch_id=external_batch_id,
            source_system=source_system,
            source_transport=source_transport,
            command_type=_parse_command_type(payload.get("command_type")),
            response_mode=_parse_response_mode(payload.get("response_mode")),
            callback_transport=callback_transport,
            callback_target=callback_target,
            expires_at_utc=expires_at_utc,
            policy_key=policy.policy_key,
            total_count=len(raw_items),
            temporal_workflow_id=req.workflow_id,
            raw_event_id=raw_event.id if raw_event is not None else None,
            now_utc=now_utc,
        )
        if batch_res.is_err:
            raise_temporal_for_domain_error(batch_res.unwrap_err())
        batch = batch_res.unwrap()

        commands: list[DeviceCommand] = []
        seen_ext_ids: set[str] = set()
        for idx, item in enumerate(raw_items):
            if idx % 500 == 0:
                _heartbeat_if_active(("init", idx))
            if not isinstance(item, dict):
                raise_temporal_for_domain_error(
                    ValidationError(
                        code="INVALID_COMMAND_ITEM",
                        message=f"Command item at index {idx} must be a JSON object.",
                        remediation_hint="Ensure every command item has meter_serial.",
                    )
                )
            raw_serial = item.get("meter_serial")
            if not isinstance(raw_serial, str) or not raw_serial.strip():
                raise_temporal_for_domain_error(
                    ValidationError(
                        code="MISSING_METER_SERIAL",
                        message=f"Command item at index {idx} is missing non-empty 'meter_serial'.",
                        remediation_hint="Include 'meter_serial' on every command entry.",
                    )
                )
            meter_serial = raw_serial.strip()
            raw_ext_cmd = item.get("external_command_id") or item.get("command_id")
            ext_cmd_id = (
                raw_ext_cmd.strip()
                if isinstance(raw_ext_cmd, str) and raw_ext_cmd.strip()
                else f"{external_batch_id}:{idx}:{meter_serial}"
            )
            if ext_cmd_id in seen_ext_ids:
                ext_cmd_id = f"{ext_cmd_id}:{idx}"
            seen_ext_ids.add(ext_cmd_id)

            raw_sp = item.get("service_point_code")
            raw_acct = item.get("account_number")
            item_exp = _parse_optional_iso_utc(item.get("expires_at_utc"))
            cmd_exp = item_exp if (item_exp is not None and item_exp > now_utc) else expires_at_utc

            cmd_res = DeviceCommand.create(
                batch_id=batch.id,
                external_command_id=ext_cmd_id,
                meter_serial=meter_serial,
                service_point_code=raw_sp.strip() if isinstance(raw_sp, str) else None,
                account_number=raw_acct.strip() if isinstance(raw_acct, str) else None,
                expires_at_utc=cmd_exp,
            )
            if cmd_res.is_err:
                raise_temporal_for_domain_error(cmd_res.unwrap_err())
            commands.append(cmd_res.unwrap())

        create_res = await self._command_repo.create_batch_with_commands(batch, commands)
        if create_res.is_err:
            raise_temporal_for_domain_error(create_res.unwrap_err())
        persisted_batch, _persisted_cmds = create_res.unwrap()

        logger.info(
            "disconnect_batch_initialized",
            batch_id=persisted_batch.id,
            external_batch_id=persisted_batch.external_batch_id,
            source_system=persisted_batch.source_system,
            policy_key=persisted_batch.policy_key,
            total_count=persisted_batch.total_count,
            response_mode=persisted_batch.response_mode.value,
            callback_transport=persisted_batch.callback_transport.value,
        )
        return InitializeBatchResultDto(
            batch_id=persisted_batch.id,
            external_batch_id=persisted_batch.external_batch_id,
            total_count=persisted_batch.total_count,
            expires_at_utc=persisted_batch.expires_at_utc,
            policy_key=persisted_batch.policy_key,
            already_terminal=persisted_batch.is_terminal,
        )

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_EVALUATE_DISCONNECT_WINDOW)
    async def evaluate_disconnect_window(
        self,
        req: EvaluateBatchWindowRequestDto,
    ) -> EvaluateBatchWindowResultDto:
        """Evaluate DB DisconnectPolicy & UtilityCalendarEvents for regulatory window clearance."""
        batch = await self._command_repo.get_batch_by_id(req.batch_id)
        if batch is None:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="COMMAND_BATCH_NOT_FOUND",
                    message=f"DeviceCommandBatch '{req.batch_id}' not found.",
                    remediation_hint="Verify the batch was initialized cleanly.",
                )
            )
        now_utc = _ensure_utc(req.now_utc)
        effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
        policy = await self._load_active_policy(effective_policy_key)
        calendar_events = await self._policy_repo.list_calendar_events(
            start_date=now_utc.date() - timedelta(days=2),
            active_only=True,
        )
        win_res = evaluate_window_policy(
            now_utc=now_utc,
            policy=policy,
            calendar_events=calendar_events,
            expires_at_utc=batch.expires_at_utc,
        )

        if win_res.decision is WindowDecisionKind.DEFER_UNTIL:
            if (
                not batch.is_terminal
                and batch.status is not DeviceCommandBatchStatus.WAITING_WINDOW
            ):
                tr_res = batch.transition(status=DeviceCommandBatchStatus.WAITING_WINDOW)
                if tr_res.is_ok:
                    save_b = await self._command_repo.save_batch(tr_res.unwrap())
                    if save_b.is_err:
                        raise_temporal_for_domain_error(save_b.unwrap_err())
            offset = 0
            while True:
                _heartbeat_if_active(("window_defer", offset))
                pending_page = await self._command_repo.list_commands_by_batch_and_status(
                    batch.id,
                    (DeviceCommandStatus.PENDING,),
                    limit=_BATCH_PAGE_SIZE,
                    offset=0,
                )
                if not pending_page:
                    break
                waiting_updates: list[DeviceCommand] = []
                for cmd in pending_page:
                    w_res = cmd.mark_waiting_window(
                        reason_code=win_res.reason_code,
                        detail=win_res.detail,
                    )
                    if w_res.is_ok:
                        waiting_updates.append(w_res.unwrap())
                if not waiting_updates:
                    break
                save_c = await self._command_repo.save_commands(waiting_updates)
                if save_c.is_err:
                    raise_temporal_for_domain_error(save_c.unwrap_err())
                offset += len(waiting_updates)
                if len(pending_page) < _BATCH_PAGE_SIZE:
                    break

        logger.info(
            "disconnect_window_evaluated",
            batch_id=batch.id,
            decision=win_res.decision.value,
            reason_code=win_res.reason_code.value,
            next_open_utc=win_res.next_open_utc.isoformat() if win_res.next_open_utc else None,
        )
        return EvaluateBatchWindowResultDto(
            decision=win_res.decision.value,
            reason_code=win_res.reason_code.value,
            detail=win_res.detail,
            next_open_utc=win_res.next_open_utc,
            window_closes_at_utc=win_res.window_closes_at_utc,
            expires_at_utc=batch.expires_at_utc,
        )

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_PLAN_DISCONNECT_DISPATCH)
    async def evaluate_and_plan_disconnect_dispatch(
        self,
        req: PlanDispatchRequestDto,
    ) -> PlanDispatchResultDto:
        """Screen every pending meter for safety, live CIS payment, outages, and HES bindings."""
        batch = await self._command_repo.get_batch_by_id(req.batch_id)
        if batch is None:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="COMMAND_BATCH_NOT_FOUND",
                    message=f"DeviceCommandBatch '{req.batch_id}' not found.",
                    remediation_hint="Verify the batch exists before planning dispatch.",
                )
            )
        now_utc = _ensure_utc(req.now_utc)
        effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
        policy = await self._load_active_policy(effective_policy_key)

        if not batch.is_terminal and batch.status is not DeviceCommandBatchStatus.PROCESSING:
            tr_res = batch.transition(status=DeviceCommandBatchStatus.PROCESSING)
            if tr_res.is_ok:
                save_b = await self._command_repo.save_batch(tr_res.unwrap())
                if save_b.is_err:
                    raise_temporal_for_domain_error(save_b.unwrap_err())
                batch = save_b.unwrap()

        active_commands: list[DeviceCommand] = []
        offset = 0
        while True:
            _heartbeat_if_active(("plan_load", offset))
            page = await self._command_repo.list_commands_by_batch_and_status(
                batch.id,
                (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW),
                limit=_BATCH_PAGE_SIZE,
                offset=offset,
            )
            active_commands.extend(page)
            if len(page) < _BATCH_PAGE_SIZE:
                break
            offset += len(page)
        if not active_commands:
            return PlanDispatchResultDto(groups=(), eligible_count=0, pre_terminal_count=0)

        meter_serials = tuple(dict.fromkeys(c.meter_serial for c in active_commands))
        _heartbeat_if_active(("plan_master_data", len(meter_serials)))
        assets_by_serial = await self._meter_asset_repo.get_current_by_serials(meter_serials)
        topologies_by_serial = await self._meter_asset_repo.get_current_topology_by_serials(
            meter_serials
        )
        bindings_by_serial = await self._meter_hes_binding_repo.get_by_serials(meter_serials)
        open_outage_serials = await self._meter_event_repo.list_open_event_meter_serials(
            meter_serials, event_category=MeterEventCategory.OUTAGE
        )

        # Resolve service_point -> account_number in bulk (zero N+1 queries).
        sp_codes_to_lookup: set[str] = set()
        for cmd in active_commands:
            if cmd.account_number is None:
                asset = assets_by_serial.get(cmd.meter_serial)
                sp_code = cmd.service_point_code or (asset.service_point_code if asset else None)
                if sp_code:
                    sp_codes_to_lookup.add(sp_code)
        sp_map = (
            await self._service_point_repo.get_by_codes(sorted(sp_codes_to_lookup))
            if sp_codes_to_lookup
            else {}
        )
        sp_account_map: dict[str, str] = {
            code: sp.account_number for code, sp in sp_map.items() if sp.account_number
        }

        resolved_accounts: dict[str, str | None] = {}
        resolved_sp_codes: dict[str, str | None] = {}
        for cmd in active_commands:
            asset = assets_by_serial.get(cmd.meter_serial)
            sp_code = cmd.service_point_code or (asset.service_point_code if asset else None)
            resolved_sp_codes[cmd.id] = sp_code
            acct = cmd.account_number or (sp_account_map.get(sp_code) if sp_code else None)
            resolved_accounts[cmd.id] = acct

        unique_accounts = tuple(
            dict.fromkeys(acct for acct in resolved_accounts.values() if acct is not None)
        )
        consumers_by_account: dict[str, Consumer] = (
            dict(await self._consumer_repo.get_by_account_numbers(unique_accounts))
            if unique_accounts
            else {}
        )

        # Live CIS Billing re-check (Fail-Closed on any CIS error or missing account).
        billing_by_account: dict[str, MeterBillingStatusSnapshot] = {}
        if policy.require_payment_recheck and unique_accounts:
            _heartbeat_if_active(("plan_cis_billing", len(unique_accounts)))
            cis_res = await self._cis_billing_port.fetch_billing_status(
                unique_accounts,
                correlation_id=req.correlation_id,
            )
            if cis_res.is_ok:
                billing_by_account = cis_res.unwrap()
            else:
                logger.error(
                    "disconnect_cis_billing_check_failed_closed",
                    batch_id=batch.id,
                    account_count=len(unique_accounts),
                    error_code=cis_res.unwrap_err().code,
                    error=cis_res.unwrap_err().message,
                )

        # Feeder-scoped moratoriums for today's utility-local date.
        local_date = now_utc.astimezone(ZoneInfo(policy.iana_timezone)).date()
        calendar_events = await self._policy_repo.list_calendar_events(
            start_date=local_date,
            end_date=local_date,
            active_only=True,
        )
        feeder_moratoriums: dict[str, str] = {
            ev.scope_feeder_id: ev.name
            for ev in calendar_events
            if ev.is_active
            and ev.event_date == local_date
            and ev.scope_feeder_id is not None
            and ev.kind in _MORATORIUM_KINDS
        }

        updated_commands: list[DeviceCommand] = []
        pre_terminal_commands: list[DeviceCommand] = []
        grouped_counts: dict[tuple[str, str | None], int] = {}

        for idx, cmd in enumerate(active_commands):
            if idx % 500 == 0:
                _heartbeat_if_active(("plan_eval", idx))
            asset = assets_by_serial.get(cmd.meter_serial)
            topo = topologies_by_serial.get(cmd.meter_serial)
            binding: MeterHesBinding | None = bindings_by_serial.get(cmd.meter_serial)
            acct = resolved_accounts[cmd.id]
            sp_code = resolved_sp_codes[cmd.id]
            consumer = consumers_by_account.get(acct) if acct is not None else None
            feeder_id = topo.feeder_id if topo is not None else None
            billing_snap = billing_by_account.get(acct) if acct is not None else None

            if asset is None:
                completed_at = (
                    max(now_utc, cmd.dispatched_at_utc) if cmd.dispatched_at_utc else now_utc
                )
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.SKIPPED,
                    reason_code=DisconnectReasonCode.SKIPPED_METER_NOT_ENERGIZED,
                    detail=f"Skipped: meter '{cmd.meter_serial}' not found in canonical MeterAsset directory.",
                    completed_at_utc=completed_at,
                    rule_evaluation_json={
                        "meter_serial": cmd.meter_serial,
                        "policy_key": policy.policy_key,
                        "meter_asset_found": False,
                    },
                )
                if term_res.is_ok:
                    term_cmd = term_res.unwrap()
                    updated_commands.append(term_cmd)
                    pre_terminal_commands.append(term_cmd)
                continue

            elig_ctx = MeterEligibilityContext(
                meter_serial=cmd.meter_serial,
                meter_lifecycle_status=asset.lifecycle_status,
                has_disconnect_relay=asset.has_disconnect_relay,
                canonical_is_life_support=consumer.is_life_support if consumer else False,
                canonical_is_critical_infrastructure=(
                    consumer.is_critical_infrastructure if consumer else False
                ),
                has_active_outage=cmd.meter_serial in open_outage_serials,
                has_hes_binding=binding is not None,
                feeder_id=feeder_id,
                feeder_moratorium_name=(
                    feeder_moratoriums.get(feeder_id) if feeder_id is not None else None
                ),
                billing_snapshot=billing_snap,
            )
            elig = evaluate_meter_eligibility(context=elig_ctx, policy=policy)
            if not elig.eligible:
                terminal_status = elig.terminal_status or DeviceCommandStatus.FAILED
                completed_at = (
                    max(now_utc, cmd.dispatched_at_utc) if cmd.dispatched_at_utc else now_utc
                )
                term_res = cmd.mark_terminal(
                    status=terminal_status,
                    reason_code=elig.reason_code,
                    detail=elig.detail,
                    completed_at_utc=completed_at,
                    rule_evaluation_json=elig.rule_snapshot,
                )
                if term_res.is_ok:
                    term_cmd = term_res.unwrap()
                    updated_commands.append(term_cmd)
                    pre_terminal_commands.append(term_cmd)
                continue

            if binding is None:
                continue
            enriched = DeviceCommand(
                id=cmd.id,
                batch_id=cmd.batch_id,
                external_command_id=cmd.external_command_id,
                meter_serial=cmd.meter_serial,
                service_point_code=sp_code,
                account_number=acct,
                hes_vendor=binding.hes_vendor,
                hes_connection_id=binding.source_connection_id,
                hes_transport=cmd.hes_transport,
                hes_device_id=binding.hes_device_id,
                hes_command_id=cmd.hes_command_id,
                hes_dispatch_mode=cmd.hes_dispatch_mode,
                status=cmd.status,
                outcome_reason_code=elig.reason_code,
                outcome_detail=elig.detail,
                rule_evaluation_json=elig.rule_snapshot,
                late_callback_json=cmd.late_callback_json,
                hes_delivery_ledger_id=cmd.hes_delivery_ledger_id,
                mdm_callback_delivery_id=cmd.mdm_callback_delivery_id,
                dispatched_at_utc=cmd.dispatched_at_utc,
                expires_at_utc=cmd.expires_at_utc,
                completed_at_utc=cmd.completed_at_utc,
            )
            updated_commands.append(enriched)
            group_key = (binding.hes_vendor, binding.source_connection_id)
            grouped_counts[group_key] = grouped_counts.get(group_key, 0) + 1

        if updated_commands:
            for save_off in range(0, len(updated_commands), _BATCH_PAGE_SIZE):
                _heartbeat_if_active(("plan_save", save_off))
                save_res = await self._command_repo.save_commands(
                    updated_commands[save_off : save_off + _BATCH_PAGE_SIZE]
                )
                if save_res.is_err:
                    raise_temporal_for_domain_error(save_res.unwrap_err())

        if batch.response_mode is CommandResponseMode.STREAMING:
            for idx, pre_cmd in enumerate(pre_terminal_commands):
                if idx % 25 == 0:
                    _heartbeat_if_active(("plan_stream_cb", idx))
                await self._deliver_streaming_command_callback(
                    batch=batch,
                    cmd=pre_cmd,
                    correlation_id=req.correlation_id,
                )

        groups = tuple(
            HesDispatchGroupDto(
                hes_vendor=hes_vendor,
                hes_connection_id=hes_conn_id,
                pending_count=cnt,
                max_commands_per_min=policy.max_commands_per_hes_per_min,
            )
            for (hes_vendor, hes_conn_id), cnt in sorted(
                grouped_counts.items(),
                key=lambda item: (item[0][0], item[0][1] or ""),
            )
        )
        eligible_count = sum(g.pending_count for g in groups)
        logger.info(
            "disconnect_dispatch_planned",
            batch_id=batch.id,
            eligible_count=eligible_count,
            pre_terminal_count=len(pre_terminal_commands),
            hes_group_count=len(groups),
        )
        return PlanDispatchResultDto(
            groups=groups,
            eligible_count=eligible_count,
            pre_terminal_count=len(pre_terminal_commands),
            chunk_size=DEFAULT_HES_DISPATCH_CHUNK_SIZE,
        )

    @activity_tier((WorkflowTaskQueue.DEFAULT, ActivityQueueTarget.EGRESS))
    @activity.defn(name=ACTIVITY_DISPATCH_HES_CHUNK)
    async def dispatch_hes_command_chunk(
        self,
        req: DispatchHesChunkRequestDto,
    ) -> DispatchHesChunkResultDto:
        """Dispatch one bounded Claim-Check chunk of eligible meter commands to an HES."""
        batch = await self._command_repo.get_batch_by_id(req.batch_id)
        if batch is None:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="COMMAND_BATCH_NOT_FOUND",
                    message=f"DeviceCommandBatch '{req.batch_id}' not found.",
                    remediation_hint="Verify batch initialization succeeded.",
                )
            )
        now_utc = _ensure_utc(req.now_utc)
        safe_limit = max(1, req.limit)
        if req.command_ids:
            chunk_commands = await self._command_repo.get_commands_by_ids(req.command_ids)
            has_more = False
        else:
            fetched = await self._command_repo.list_pending_commands_for_hes(
                batch.id,
                hes_vendor=req.hes_vendor,
                hes_connection_id=req.hes_connection_id,
                limit=safe_limit + 1,
            )
            has_more = len(fetched) > safe_limit
            chunk_commands = fetched[:safe_limit]

        sync_terminal_count = 0
        async_dispatched_count = 0
        failed_count = 0
        processed_count = 0

        for idx, cmd in enumerate(chunk_commands):
            _heartbeat_if_active(("dispatch_chunk", idx))
            if cmd.is_terminal:
                continue
            if cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC:
                async_dispatched_count += 1
                continue
            processed_count += 1

            hes_device_id = cmd.hes_device_id
            hes_connection_id = cmd.hes_connection_id or req.hes_connection_id
            hes_vendor = cmd.hes_vendor or req.hes_vendor
            if not hes_device_id:
                binding = await self._meter_hes_binding_repo.get_by_serial(cmd.meter_serial)
                if binding is None:
                    term_res = cmd.mark_terminal(
                        status=DeviceCommandStatus.FAILED,
                        reason_code=DisconnectReasonCode.FAILED_NO_HES_BINDING,
                        detail="Failed: meter lost HES binding prior to dispatch.",
                        completed_at_utc=now_utc,
                    )
                    if term_res.is_ok:
                        saved = await self._command_repo.save_commands((term_res.unwrap(),))
                        if saved.is_err:
                            raise_temporal_for_domain_error(saved.unwrap_err())
                        if saved.unwrap():
                            await self._deliver_streaming_command_callback(
                                batch=batch,
                                cmd=saved.unwrap()[0],
                                correlation_id=req.correlation_id,
                            )
                    failed_count += 1
                    continue
                hes_device_id = binding.hes_device_id
                hes_vendor = binding.hes_vendor
                hes_connection_id = hes_connection_id or binding.source_connection_id

            dispatch_res = await self._hes_command_port.dispatch_device_command(
                batch_id=batch.id,
                command=cmd,
                hes_vendor=hes_vendor,
                hes_device_id=hes_device_id,
                hes_connection_id=hes_connection_id,
                command_type=batch.command_type,
                correlation_id=req.correlation_id,
                expires_at_utc=cmd.expires_at_utc,
            )
            if dispatch_res.is_err:
                err = dispatch_res.unwrap_err()
                if _is_retryable_delivery_error(err):
                    _raise_for_retryable_delivery_error(err)
                if err.code == _DELIVERY_STALE_IN_FLIGHT_CODE:
                    raise_temporal_for_domain_error(err)
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.FAILED,
                    reason_code=DisconnectReasonCode.FAILED_COMM_ERROR,
                    detail=err.message,
                    completed_at_utc=now_utc,
                    hes_vendor=hes_vendor,
                    hes_connection_id=hes_connection_id,
                    hes_device_id=hes_device_id,
                )
                if term_res.is_ok:
                    saved = await self._command_repo.save_commands((term_res.unwrap(),))
                    if saved.is_err:
                        raise_temporal_for_domain_error(saved.unwrap_err())
                    if saved.unwrap():
                        await self._deliver_streaming_command_callback(
                            batch=batch,
                            cmd=saved.unwrap()[0],
                            correlation_id=req.correlation_id,
                        )
                failed_count += 1
                continue

            outcome = dispatch_res.unwrap()
            dispatched_at = max(now_utc, outcome.dispatched_at_utc)
            if outcome.dispatch_mode is HesDispatchMode.SYNC_TERMINAL:
                term_status = outcome.terminal_status or DeviceCommandStatus.FAILED
                term_reason = outcome.outcome_reason_code or (
                    DisconnectReasonCode.HES_DISCONNECTED
                    if term_status is DeviceCommandStatus.SUCCEEDED
                    else DisconnectReasonCode.FAILED_COMM_ERROR
                )
                term_res = cmd.mark_terminal(
                    status=term_status,
                    reason_code=term_reason,
                    detail=outcome.outcome_detail or "HES completed synchronous command.",
                    completed_at_utc=dispatched_at,
                    dispatched_at_utc=dispatched_at,
                    hes_vendor=outcome.hes_vendor,
                    hes_connection_id=outcome.hes_connection_id,
                    hes_transport=outcome.hes_transport,
                    hes_device_id=hes_device_id,
                    hes_command_id=outcome.hes_command_id,
                    hes_dispatch_mode=HesDispatchMode.SYNC_TERMINAL,
                    hes_delivery_ledger_id=outcome.delivery_ledger_id,
                )
                if term_res.is_err:
                    raise_temporal_for_domain_error(term_res.unwrap_err())
                saved = await self._command_repo.save_commands((term_res.unwrap(),))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                persisted_cmd = saved.unwrap()[0]
                await self._deliver_streaming_command_callback(
                    batch=batch,
                    cmd=persisted_cmd,
                    correlation_id=req.correlation_id,
                )
                if term_status is DeviceCommandStatus.SUCCEEDED:
                    sync_terminal_count += 1
                else:
                    failed_count += 1
            else:
                async_res = cmd.mark_dispatched_async(
                    hes_vendor=outcome.hes_vendor,
                    hes_connection_id=outcome.hes_connection_id,
                    hes_transport=outcome.hes_transport,
                    hes_device_id=hes_device_id,
                    hes_command_id=outcome.hes_command_id,
                    hes_delivery_ledger_id=outcome.delivery_ledger_id,
                    dispatched_at_utc=dispatched_at,
                )
                if async_res.is_err:
                    raise_temporal_for_domain_error(async_res.unwrap_err())
                saved = await self._command_repo.save_commands((async_res.unwrap(),))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                async_dispatched_count += 1

        logger.info(
            "disconnect_hes_chunk_dispatched",
            batch_id=batch.id,
            hes_vendor=req.hes_vendor,
            chunk_size=len(chunk_commands),
            processed_count=processed_count,
            sync_terminal_count=sync_terminal_count,
            async_dispatched_count=async_dispatched_count,
            failed_count=failed_count,
            has_more=has_more,
        )
        return DispatchHesChunkResultDto(
            sync_terminal_count=sync_terminal_count,
            async_dispatched_count=async_dispatched_count,
            failed_count=failed_count,
            processed_count=processed_count,
            has_more=has_more,
        )

    async def _resolve_signal_payload(
        self,
        *,
        raw_event_id: str,
        bronze_uri: str | None,
    ) -> JsonDict:
        if not raw_event_id.strip() and not bronze_uri:
            return {}
        res = await self._load_raw_event_json(
            raw_event_id=raw_event_id,
            bronze_uri=bronze_uri,
        )
        if res.is_err:
            err = res.unwrap_err()
            logger.error(
                "disconnect_signal_payload_load_failed",
                raw_event_id=raw_event_id,
                error_code=err.code,
                error=err.message,
            )
            raise_temporal_for_domain_error(err)
        return res.unwrap()

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_PROCESS_DISCONNECT_SIGNALS)
    async def process_disconnect_signals_batch(
        self,
        req: ProcessSignalsBatchRequestDto,
    ) -> ProcessSignalsBatchResultDto:
        """Process micro-batched HES callback and payment-cleared Claim-Check signals."""
        batch = await self._command_repo.get_batch_by_id(req.batch_id)
        if batch is None:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="COMMAND_BATCH_NOT_FOUND",
                    message=f"DeviceCommandBatch '{req.batch_id}' not found.",
                    remediation_hint="Verify batch exists before processing signals.",
                )
            )
        now_utc = _ensure_utc(req.now_utc)
        processed_payment = 0
        cached_index: _BatchCommandIndex | None = None

        async def _ensure_batch_index() -> _BatchCommandIndex:
            nonlocal cached_index
            if cached_index is None:
                all_cmds = await self._load_all_batch_commands(batch.id)
                cached_index = _BatchCommandIndex.from_commands(all_cmds)
            return cached_index

        for idx, pay_sig in enumerate(req.payment_signals):
            _heartbeat_if_active(("payment_signal", idx))
            payload = await self._resolve_signal_payload(
                raw_event_id=pay_sig.raw_event_id,
                bronze_uri=pay_sig.bronze_uri,
            )
            raw_payload_acct = payload.get("account_number")
            acct: str | None = (
                pay_sig.account_number
                or (raw_payload_acct if isinstance(raw_payload_acct, str) else None)
                or (pay_sig.correlation_key if pay_sig.correlation_key.strip() else None)
            )
            raw_payload_serial = payload.get("meter_serial")
            serial: str | None = pay_sig.meter_serial or (
                raw_payload_serial if isinstance(raw_payload_serial, str) else None
            )
            raw_payload_ref = payload.get("payment_reference")
            pay_ref: str | None = pay_sig.payment_reference or (
                raw_payload_ref if isinstance(raw_payload_ref, str) else None
            )
            detail = (
                f"Skipped: payment cleared mid-wait (ref={pay_ref})."
                if pay_ref
                else "Skipped: payment cleared prior to HES disconnect dispatch."
            )
            clean_acct = acct.strip() if isinstance(acct, str) and acct.strip() else None
            clean_serial = serial.strip() if isinstance(serial, str) and serial.strip() else None

            candidates: list[DeviceCommand] = []
            if clean_acct:
                candidates.extend(
                    await self._command_repo.list_commands_by_batch_and_accounts(
                        batch.id, (clean_acct,)
                    )
                )
            if clean_serial and not candidates:
                batch_index = await _ensure_batch_index()
                for cid in batch_index.by_serial.get(clean_serial, ()):
                    matched = batch_index.by_id.get(cid)
                    if matched is not None and matched.status in (
                        DeviceCommandStatus.PENDING,
                        DeviceCommandStatus.WAITING_WINDOW,
                    ):
                        candidates.append(matched)

            seen_cids: set[str] = set()
            for cmd in candidates:
                if cmd.id in seen_cids:
                    continue
                seen_cids.add(cmd.id)
                if cmd.status not in (
                    DeviceCommandStatus.PENDING,
                    DeviceCommandStatus.WAITING_WINDOW,
                ):
                    continue
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.SKIPPED,
                    reason_code=DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED,
                    detail=detail,
                    completed_at_utc=now_utc,
                )
                if term_res.is_ok:
                    saved = await self._command_repo.save_commands((term_res.unwrap(),))
                    if saved.is_err:
                        raise_temporal_for_domain_error(saved.unwrap_err())
                    if saved.unwrap():
                        delivered = await self._deliver_streaming_command_callback(
                            batch=batch,
                            cmd=saved.unwrap()[0],
                            correlation_id=req.correlation_id,
                        )
                        if cached_index is not None:
                            cached_index.update(delivered)
                        processed_payment += 1
            await self._mark_raw_event_normalized(pay_sig.raw_event_id, now_utc)

        processed_hes = 0
        for idx, hes_sig in enumerate(req.hes_signals):
            _heartbeat_if_active(("hes_signal", idx))
            payload = await self._resolve_signal_payload(
                raw_event_id=hes_sig.raw_event_id,
                bronze_uri=hes_sig.bronze_uri,
            )
            target_cmd = await self._resolve_hes_signal_command(
                batch_id=batch.id,
                sig=hes_sig,
                payload=payload,
                load_batch_index=_ensure_batch_index,
            )
            if target_cmd is None:
                logger.error(
                    "disconnect_hes_signal_unmatched",
                    batch_id=batch.id,
                    correlation_key=hes_sig.correlation_key,
                    command_id=hes_sig.command_id,
                    hes_command_id=hes_sig.hes_command_id,
                )
                await self._mark_raw_event_normalized(hes_sig.raw_event_id, now_utc)
                continue

            if target_cmd.is_terminal:
                if (
                    batch.response_mode is CommandResponseMode.STREAMING
                    and target_cmd.mdm_callback_delivery_id is None
                    and target_cmd.status
                    not in (DeviceCommandStatus.EXPIRED, DeviceCommandStatus.CANCELLED)
                ):
                    delivered = await self._deliver_streaming_command_callback(
                        batch=batch,
                        cmd=target_cmd,
                        correlation_id=req.correlation_id,
                    )
                    if cached_index is not None:
                        cached_index.update(delivered)
                    processed_hes += 1
                    await self._mark_raw_event_normalized(hes_sig.raw_event_id, now_utc)
                    continue
                late_payload: JsonDict = (
                    dict(payload)
                    if payload
                    else {
                        "status": hes_sig.status or "UNKNOWN",
                        "hes_command_id": hes_sig.hes_command_id,
                        "detail": hes_sig.detail,
                        "received_at_utc": now_utc.isoformat(),
                    }
                )
                audited = target_cmd.record_late_callback(late_payload)
                saved = await self._command_repo.save_commands((audited,))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                if cached_index is not None and saved.unwrap():
                    cached_index.update(saved.unwrap()[0])
                processed_hes += 1
                await self._mark_raw_event_normalized(hes_sig.raw_event_id, now_utc)
                continue

            term_status, reason_code, detail = _parse_hes_callback_outcome(payload, hes_sig)
            completed_at = (
                max(now_utc, target_cmd.dispatched_at_utc)
                if target_cmd.dispatched_at_utc is not None
                else now_utc
            )
            term_res = target_cmd.mark_terminal(
                status=term_status,
                reason_code=reason_code,
                detail=detail,
                completed_at_utc=completed_at,
            )
            if term_res.is_ok:
                saved = await self._command_repo.save_commands((term_res.unwrap(),))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                delivered = await self._deliver_streaming_command_callback(
                    batch=batch,
                    cmd=saved.unwrap()[0],
                    correlation_id=req.correlation_id,
                )
                if cached_index is not None:
                    cached_index.update(delivered)
                processed_hes += 1
            await self._mark_raw_event_normalized(hes_sig.raw_event_id, now_utc)

        status_counts = await self._command_repo.count_commands_by_status(batch.id)
        remaining_async = status_counts.get(DeviceCommandStatus.DISPATCHED_ASYNC, 0)
        return ProcessSignalsBatchResultDto(
            processed_hes_signals=processed_hes,
            processed_payment_signals=processed_payment,
            remaining_async_count=remaining_async,
        )

    async def _resolve_hes_signal_command(
        self,
        *,
        batch_id: str,
        sig: HesCommandResultSignal,
        payload: JsonDict,
        load_batch_index: Callable[[], Awaitable[_BatchCommandIndex]],
    ) -> DeviceCommand | None:
        raw_payload_cmd_id = payload.get("command_id")
        raw_cmd_id: str | None = sig.command_id or (
            raw_payload_cmd_id if isinstance(raw_payload_cmd_id, str) else None
        )
        for candidate_id in (raw_cmd_id, sig.correlation_key):
            if candidate_id and candidate_id.strip():
                found = await self._command_repo.get_command_by_id(candidate_id.strip())
                if found is not None and found.batch_id == batch_id:
                    return found

        raw_payload_hes_cmd = payload.get("hes_command_id")
        hes_cmd_id: str | None = (
            sig.hes_command_id
            or (raw_payload_hes_cmd if isinstance(raw_payload_hes_cmd, str) else None)
            or (sig.correlation_key if sig.correlation_key.strip() else None)
        )
        raw_payload_vendor = payload.get("hes_vendor")
        hes_vendor: str | None = sig.hes_vendor or (
            raw_payload_vendor if isinstance(raw_payload_vendor, str) else None
        )
        if hes_cmd_id and hes_cmd_id.strip() and hes_vendor and hes_vendor.strip():
            found = await self._command_repo.get_command_by_hes_command_id(
                hes_vendor=hes_vendor.strip().lower(),
                hes_command_id=hes_cmd_id.strip(),
            )
            if found is not None and found.batch_id == batch_id:
                return found

        # Targeted O(1) fallback via lazily cached batch index when vendor was omitted.
        raw_ext = payload.get("external_command_id")
        clean_ext = raw_ext.strip() if isinstance(raw_ext, str) and raw_ext.strip() else None
        clean_hc = hes_cmd_id.strip() if hes_cmd_id and hes_cmd_id.strip() else None
        clean_ck = sig.correlation_key.strip() if sig.correlation_key.strip() else None
        if clean_hc or clean_ext or clean_ck:
            batch_index = await load_batch_index()
            if clean_hc and clean_hc in batch_index.by_hes_cmd:
                return batch_index.by_id.get(batch_index.by_hes_cmd[clean_hc])
            if clean_ext and clean_ext in batch_index.by_ext_cmd:
                return batch_index.by_id.get(batch_index.by_ext_cmd[clean_ext])
            if clean_ck:
                if clean_ck in batch_index.by_hes_cmd:
                    return batch_index.by_id.get(batch_index.by_hes_cmd[clean_ck])
                if clean_ck in batch_index.by_ext_cmd:
                    return batch_index.by_id.get(batch_index.by_ext_cmd[clean_ck])
        return None

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_FINALIZE_DISCONNECT_BATCH)
    async def finalize_disconnect_batch(
        self,
        req: FinalizeDisconnectBatchRequestDto,
    ) -> FinalizeDisconnectBatchResultDto:
        """Close non-terminal commands, cancel HES on expiry/cancel, and deliver final MDM callback."""
        batch = await self._command_repo.get_batch_by_id(req.batch_id)
        if batch is None:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="COMMAND_BATCH_NOT_FOUND",
                    message=f"DeviceCommandBatch '{req.batch_id}' not found.",
                    remediation_hint="Verify batch exists before finalization.",
                )
            )
        now_utc = _ensure_utc(req.now_utc)
        effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
        policy = await self._policy_repo.get_policy(effective_policy_key)
        cancel_hes_on_expiry = policy.cancel_hes_on_expiry if policy is not None else True
        commands = await self._load_all_batch_commands(batch.id)
        final_commands: list[DeviceCommand] = []
        to_persist: list[DeviceCommand] = []
        is_cancelled = req.finalization_reason is FinalizationReason.CANCELLED
        is_expired_before_window = (
            req.finalization_reason is FinalizationReason.EXPIRED_BEFORE_WINDOW
        )

        for idx, cmd in enumerate(commands):
            if idx % 50 == 0:
                _heartbeat_if_active(("finalize", idx))
            if cmd.is_terminal:
                final_commands.append(cmd)
                continue

            completed_at = (
                max(now_utc, cmd.dispatched_at_utc)
                if cmd.dispatched_at_utc is not None
                else now_utc
            )
            if is_cancelled:
                if cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC and cmd.hes_command_id:
                    _heartbeat_if_active(("finalize_hes_cancel", idx, cmd.id))
                    await self._best_effort_hes_cancel(
                        batch_id=batch.id,
                        cmd=cmd,
                        reason=req.cancel_reason or "Cancelled by operator",
                        correlation_id=req.correlation_id,
                    )
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.CANCELLED,
                    reason_code=DisconnectReasonCode.CANCELLED_BY_OPERATOR,
                    detail=req.cancel_reason or "Cancelled by operator.",
                    completed_at_utc=completed_at,
                )
            elif is_expired_before_window:
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.EXPIRED,
                    reason_code=DisconnectReasonCode.EXPIRED_BEFORE_WINDOW,
                    detail="Command expired before regulatory disconnect window opened.",
                    completed_at_utc=completed_at,
                )
            else:
                if (
                    cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC
                    and cancel_hes_on_expiry
                    and cmd.hes_command_id
                ):
                    _heartbeat_if_active(("finalize_hes_cancel", idx, cmd.id))
                    await self._best_effort_hes_cancel(
                        batch_id=batch.id,
                        cmd=cmd,
                        reason="Command TTL expired while awaiting HES confirmation",
                        correlation_id=req.correlation_id,
                    )
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.EXPIRED,
                    reason_code=DisconnectReasonCode.EXPIRED_AWAITING_HES,
                    detail="Command TTL expired before HES returned a terminal outcome.",
                    completed_at_utc=completed_at,
                )

            if term_res.is_ok:
                closed = term_res.unwrap()
                final_commands.append(closed)
                to_persist.append(closed)
                if len(to_persist) >= _FINALIZE_FLUSH_CHUNK_SIZE:
                    _heartbeat_if_active(("finalize_save_chunk", idx))
                    save_c = await self._command_repo.save_commands(to_persist)
                    if save_c.is_err:
                        raise_temporal_for_domain_error(save_c.unwrap_err())
                    to_persist.clear()
            else:
                final_commands.append(cmd)

        if to_persist:
            _heartbeat_if_active(("finalize_save_tail", len(to_persist)))
            save_c = await self._command_repo.save_commands(to_persist)
            if save_c.is_err:
                raise_temporal_for_domain_error(save_c.unwrap_err())
            to_persist.clear()

        if batch.response_mode is CommandResponseMode.STREAMING:
            swept_commands: list[DeviceCommand] = []
            for idx, final_cmd in enumerate(final_commands):
                if final_cmd.mdm_callback_delivery_id is None:
                    _heartbeat_if_active(("finalize_stream_sweep", idx))
                    delivered_cmd = await self._deliver_streaming_command_callback(
                        batch=batch,
                        cmd=final_cmd,
                        correlation_id=req.correlation_id,
                    )
                    swept_commands.append(delivered_cmd)
                else:
                    swept_commands.append(final_cmd)
            final_commands = swept_commands

        counts = _count_command_outcomes(final_commands)
        batch_status = _resolve_terminal_batch_status(
            total_count=batch.total_count,
            counts=counts,
            cancelled=is_cancelled,
        )

        if not batch.is_terminal:
            completed_at = max(now_utc, batch.created_at_utc)
            tr_res = batch.transition(
                status=batch_status,
                succeeded_count=counts["succeeded"],
                failed_count=counts["failed"],
                skipped_count=counts["skipped"],
                blocked_count=counts["blocked"],
                expired_count=counts["expired"],
                cancelled_count=counts["cancelled"],
                completed_at_utc=completed_at,
            )
            if tr_res.is_err:
                raise_temporal_for_domain_error(tr_res.unwrap_err())
            save_b = await self._command_repo.save_batch(tr_res.unwrap())
            if save_b.is_err:
                raise_temporal_for_domain_error(save_b.unwrap_err())
            batch = save_b.unwrap()

        event_kind = (
            MdmCallbackEventKind.BATCH_COMPLETED.value
            if batch.response_mode is CommandResponseMode.STREAMING
            else MdmCallbackEventKind.AGGREGATED_FINAL.value
        )
        callback_delivered = False
        callback_ledger_id: str | None = None
        cb_res = await self._mdm_callback_port.deliver_command_callback(
            batch=batch,
            commands=tuple(final_commands),
            event_kind=event_kind,
            idempotency_key=f"mdm-cb-final:{batch.id}",
            correlation_id=req.correlation_id,
        )
        if cb_res.is_ok:
            callback_delivered = True
            callback_ledger_id = cb_res.unwrap().delivery_ledger_id
        else:
            cb_err = cb_res.unwrap_err()
            if _is_retryable_delivery_error(cb_err):
                _raise_for_retryable_delivery_error(cb_err)
            logger.error(
                "disconnect_final_callback_failed",
                batch_id=batch.id,
                event_kind=event_kind,
                error_code=cb_err.code,
                error=cb_err.message,
            )

        await self._mark_raw_event_normalized(batch.raw_event_id, now_utc)
        logger.info(
            "disconnect_batch_finalized",
            batch_id=batch.id,
            status=batch.status.value,
            total_count=batch.total_count,
            succeeded_count=counts["succeeded"],
            failed_count=counts["failed"],
            skipped_count=counts["skipped"],
            blocked_count=counts["blocked"],
            expired_count=counts["expired"],
            cancelled_count=counts["cancelled"],
            callback_delivered=callback_delivered,
        )
        return FinalizeDisconnectBatchResultDto(
            batch_id=batch.id,
            external_batch_id=batch.external_batch_id,
            status=batch.status.value,
            total_count=batch.total_count,
            succeeded_count=counts["succeeded"],
            failed_count=counts["failed"],
            skipped_count=counts["skipped"],
            blocked_count=counts["blocked"],
            expired_count=counts["expired"],
            cancelled_count=counts["cancelled"],
            callback_delivered=callback_delivered,
            callback_delivery_ledger_id=callback_ledger_id,
        )

    async def _best_effort_hes_cancel(
        self,
        *,
        batch_id: str,
        cmd: DeviceCommand,
        reason: str,
        correlation_id: str,
    ) -> None:
        cancel_res = await self._hes_command_port.cancel_device_command(
            batch_id=batch_id,
            command=cmd,
            reason=reason,
            correlation_id=correlation_id,
        )
        if cancel_res.is_err:
            logger.error(
                "disconnect_hes_best_effort_cancel_failed",
                batch_id=batch_id,
                command_id=cmd.id,
                hes_command_id=cmd.hes_command_id,
                error=cancel_res.unwrap_err().message,
            )


def _count_command_outcomes(commands: Sequence[DeviceCommand]) -> dict[str, int]:
    counts: dict[str, int] = {
        "succeeded": 0,
        "failed": 0,
        "skipped": 0,
        "blocked": 0,
        "expired": 0,
        "cancelled": 0,
    }
    for cmd in commands:
        if cmd.status is DeviceCommandStatus.SUCCEEDED:
            counts["succeeded"] += 1
        elif cmd.status is DeviceCommandStatus.FAILED:
            counts["failed"] += 1
        elif cmd.status is DeviceCommandStatus.SKIPPED:
            counts["skipped"] += 1
        elif cmd.status is DeviceCommandStatus.BLOCKED:
            counts["blocked"] += 1
        elif cmd.status is DeviceCommandStatus.EXPIRED:
            counts["expired"] += 1
        elif cmd.status is DeviceCommandStatus.CANCELLED:
            counts["cancelled"] += 1
    return counts


def _resolve_terminal_batch_status(
    *,
    total_count: int,
    counts: dict[str, int],
    cancelled: bool,
) -> DeviceCommandBatchStatus:
    if cancelled and counts["cancelled"] > 0 and counts["succeeded"] == 0:
        return DeviceCommandBatchStatus.CANCELLED
    if counts["expired"] == total_count:
        return DeviceCommandBatchStatus.EXPIRED
    if counts["failed"] == 0 and counts["expired"] == 0 and counts["cancelled"] == 0:
        return DeviceCommandBatchStatus.COMPLETED
    return DeviceCommandBatchStatus.PARTIAL
