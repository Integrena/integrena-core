"""Pure deterministic HES terminal-outcome classifier shared by REST sync and async callbacks."""

from __future__ import annotations

from energy.entities.models.enums import DeviceCommandStatus, DisconnectReasonCode

HES_SUCCESS_STATUS_TOKENS: frozenset[str] = frozenset(
    {"SUCCEEDED", "SUCCESS", "DISCONNECTED", "COMPLETED", "OK"}
)
_NO_RELAY_REASON_TOKENS: tuple[str, ...] = ("NO_RELAY", "NO_DISCONNECT", "UNSUPPORTED")
_RELAY_FAULT_REASON_TOKEN = "RELAY"


def classify_hes_terminal_outcome(
    *,
    raw_status: str,
    raw_reason: str,
    detail: str,
    default_success_detail: str,
    missing_status_detail: str,
    failure_prefix: str,
) -> tuple[DeviceCommandStatus, DisconnectReasonCode, str]:
    """Classify a vendor HES status/reason payload into canonical terminal command outcome."""
    status_norm = raw_status.strip().upper()
    detail_norm = detail.strip()
    if status_norm in HES_SUCCESS_STATUS_TOKENS:
        return (
            DeviceCommandStatus.SUCCEEDED,
            DisconnectReasonCode.HES_DISCONNECTED,
            detail_norm or default_success_detail,
        )
    reason_norm = raw_reason.strip().upper()
    reason = DisconnectReasonCode.FAILED_COMM_ERROR
    if reason_norm:
        try:
            reason = DisconnectReasonCode(reason_norm)
        except ValueError:
            if any(tok in reason_norm for tok in _NO_RELAY_REASON_TOKENS):
                reason = DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY
            elif _RELAY_FAULT_REASON_TOKEN in reason_norm:
                reason = DisconnectReasonCode.FAILED_RELAY_FAULT
    if not status_norm:
        return (
            DeviceCommandStatus.FAILED,
            reason,
            detail_norm or missing_status_detail,
        )
    return (
        DeviceCommandStatus.FAILED,
        reason,
        detail_norm or f"{failure_prefix} '{status_norm}'.",
    )


__all__ = ["HES_SUCCESS_STATUS_TOKENS", "classify_hes_terminal_outcome"]
