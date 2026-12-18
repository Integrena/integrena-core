"""Command index and HES callback signal resolution helpers."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass

from energy.entities.models import (
    DeviceCommand,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DisconnectReasonCode,
)
from energy.logic.rules import classify_hes_terminal_outcome
from energy.workflows.contracts import HesCommandResultSignal
from seedwork import JsonDict


@dataclass
class BatchCommandIndex:
    """In-memory O(1) lookup index lazily populated at most once per signal micro-batch."""

    by_id: dict[str, DeviceCommand]
    by_serial: dict[str, list[str]]
    by_hes_cmd: dict[str, str]
    by_ext_cmd: dict[str, str]

    @classmethod
    def from_commands(cls, commands: Sequence[DeviceCommand]) -> BatchCommandIndex:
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


def parse_hes_callback_outcome(
    payload: JsonDict,
    signal: HesCommandResultSignal,
) -> tuple[DeviceCommandStatus, DisconnectReasonCode, str]:
    """Normalize an asynchronous HES callback signal/payload into a canonical terminal outcome."""
    raw_status = str(signal.status or payload.get("status") or payload.get("outcome") or "")
    raw_reason = str(
        signal.reason_code or payload.get("reason_code") or payload.get("error_code") or ""
    )
    detail = str(
        signal.detail
        or payload.get("detail")
        or payload.get("message")
        or payload.get("outcome_detail")
        or ""
    )
    return classify_hes_terminal_outcome(
        raw_status=raw_status,
        raw_reason=raw_reason,
        detail=detail,
        default_success_detail="HES confirmed asynchronous meter disconnection.",
        missing_status_detail="HES callback omitted required 'status' field (fail-closed).",
        failure_prefix="HES reported failure status",
    )


async def resolve_hes_signal_command(
    *,
    command_repo: DeviceCommandRepositoryPort,
    batch_id: str,
    sig: HesCommandResultSignal,
    payload: JsonDict,
    load_batch_index: Callable[[], Awaitable[BatchCommandIndex]],
) -> DeviceCommand | None:
    """Resolve the batch-scoped DeviceCommand referenced by an inbound HES callback signal."""
    raw_payload_cmd_id = payload.get("command_id")
    raw_cmd_id: str | None = sig.command_id or (
        raw_payload_cmd_id if isinstance(raw_payload_cmd_id, str) else None
    )
    for candidate_id in (raw_cmd_id, sig.correlation_key):
        if candidate_id and candidate_id.strip():
            found = await command_repo.get_command_by_id(candidate_id.strip())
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
        found = await command_repo.get_command_by_hes_command_id(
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
