"""Deterministic Claim-Check workflow/activity contracts for Credit-Driven Remote Disconnection."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Final


class DisconnectBatchPhase(StrEnum):
    """Lifecycle phases exposed by ``RemoteDisconnectBatchWorkflow.get_progress``."""

    INITIALIZING = "INITIALIZING"
    WAITING_WINDOW = "WAITING_WINDOW"
    PLANNING = "PLANNING"
    DISPATCHING = "DISPATCHING"
    AWAITING_CALLBACKS = "AWAITING_CALLBACKS"
    FINALIZING = "FINALIZING"
    COMPLETED = "COMPLETED"


class FinalizationReason(StrEnum):
    """Explicit reason triggering ``finalize_disconnect_batch`` (no overlapping booleans)."""

    COMPLETED = "COMPLETED"
    TTL_EXPIRED = "TTL_EXPIRED"
    EXPIRED_BEFORE_WINDOW = "EXPIRED_BEFORE_WINDOW"
    CANCELLED = "CANCELLED"


REMOTE_DISCONNECT_WORKFLOW_NAME: Final[str] = "energy.RemoteDisconnectBatchWorkflow"

REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME: Final[str] = "remote_disconnect_commands"
HES_COMMAND_RESPONSES_TRIGGER_NAME: Final[str] = "hes_command_responses"
DEFAULT_REMOTE_DISCONNECT_CONSUMER_GROUP: Final[str] = "integrena-remote-disconnect-commands"
DEFAULT_HES_RESPONSES_CONSUMER_GROUP: Final[str] = "integrena-hes-command-responses"

SIGNAL_HES_COMMAND_RESULT: Final[str] = "hes_command_result"
SIGNAL_PAYMENT_CLEARED: Final[str] = "payment_cleared"
SIGNAL_CANCEL_BATCH: Final[str] = "cancel_batch"

ACTIVITY_INIT_DISCONNECT_BATCH: Final[str] = "energy.init_disconnect_batch"
ACTIVITY_EVALUATE_DISCONNECT_WINDOW: Final[str] = "energy.evaluate_disconnect_window"
ACTIVITY_PLAN_DISCONNECT_DISPATCH: Final[str] = "energy.plan_disconnect_dispatch"
ACTIVITY_DISPATCH_HES_CHUNK: Final[str] = "energy.dispatch_hes_command_chunk"
ACTIVITY_PROCESS_DISCONNECT_SIGNALS: Final[str] = "energy.process_disconnect_signals_batch"
ACTIVITY_FINALIZE_DISCONNECT_BATCH: Final[str] = "energy.finalize_disconnect_batch"

DEFAULT_DISCONNECT_POLICY_KEY: Final[str] = "credit_disconnect_default"
DEFAULT_HES_DISPATCH_CHUNK_SIZE: Final[int] = 50
MAX_SIGNALS_PER_ACTIVITY: Final[int] = 100


@dataclass(frozen=True)
class HesCommandResultSignal:
    """Claim-Check signal payload delivered when an asynchronous HES responds for a meter command."""

    raw_event_id: str = ""
    correlation_id: str = ""
    correlation_key: str = ""
    endpoint_slug: str = ""
    event_name: str = "hes.command.result"
    bronze_uri: str | None = None
    command_id: str | None = None
    hes_vendor: str | None = None
    hes_command_id: str | None = None
    status: str | None = None
    reason_code: str | None = None
    detail: str | None = None


@dataclass(frozen=True)
class PaymentClearedSignal:
    """Claim-Check signal payload delivered when CIS reports payment received for an account."""

    raw_event_id: str = ""
    correlation_id: str = ""
    correlation_key: str = ""
    endpoint_slug: str = ""
    event_name: str = "billing.payment_cleared"
    bronze_uri: str | None = None
    account_number: str | None = None
    meter_serial: str | None = None
    payment_reference: str | None = None


@dataclass(frozen=True)
class CancelDisconnectBatchSignal:
    """Operator cancellation signal terminating remaining non-terminal commands in a batch."""

    reason: str = "Cancelled by operator"
    requested_by: str = "OPERATOR"


@dataclass(frozen=True)
class RemoteDisconnectBatchInput:
    """Transport-agnostic Claim-Check workflow input from Unified Webhook Ingress or Kafka Bridge."""

    raw_event_id: str
    correlation_id: str
    endpoint_slug: str = ""
    event_name: str = "meter.remote_disconnect"
    bronze_uri: str | None = None
    source_transport: str = "WEBHOOK"
    policy_key: str = DEFAULT_DISCONNECT_POLICY_KEY
    batch_id: str | None = None
    total_count: int = 0
    pending_async_count: int = 0
    expires_at_utc: datetime | None = None
    window_closes_at_utc: datetime | None = None
    cancel_requested: bool = False
    cancel_reason: str | None = None
    dispatched_phase_complete: bool = False
    hes_signals_backlog: tuple[HesCommandResultSignal, ...] = ()
    payment_signals_backlog: tuple[PaymentClearedSignal, ...] = ()


@dataclass(frozen=True)
class RemoteDisconnectBatchProgressDto:
    """Live query projection exposed via ``get_progress`` on ``RemoteDisconnectBatchWorkflow``."""

    batch_id: str | None
    phase: str
    total_count: int = 0
    pending_async_count: int = 0
    buffered_hes_signals: int = 0
    buffered_payment_signals: int = 0
    cancel_requested: bool = False
    next_window_open_utc: datetime | None = None
    expires_at_utc: datetime | None = None


@dataclass(frozen=True)
class RemoteDisconnectBatchOutcomeDto:
    """Terminal summary returned when a ``RemoteDisconnectBatchWorkflow`` completes."""

    batch_id: str
    external_batch_id: str
    status: str
    total_count: int
    succeeded_count: int
    failed_count: int
    skipped_count: int
    blocked_count: int
    expired_count: int
    cancelled_count: int = 0
    callback_delivered: bool = False
    callback_delivery_ledger_id: str | None = None


@dataclass(frozen=True)
class InitializeBatchRequestDto:
    """Request to materialize a durable DeviceCommandBatch and per-meter DeviceCommands."""

    raw_event_id: str
    correlation_id: str
    workflow_id: str
    endpoint_slug: str = ""
    bronze_uri: str | None = None
    source_transport: str = "WEBHOOK"
    policy_key: str = DEFAULT_DISCONNECT_POLICY_KEY
    now_utc: datetime | None = None


@dataclass(frozen=True)
class InitializeBatchResultDto:
    """Lightweight Claim-Check reference returned after persisting the batch & commands."""

    batch_id: str
    external_batch_id: str
    total_count: int
    expires_at_utc: datetime
    policy_key: str = DEFAULT_DISCONNECT_POLICY_KEY
    already_terminal: bool = False


@dataclass(frozen=True)
class EvaluateBatchWindowRequestDto:
    """Request to evaluate DB disconnect policy + utility calendar at ``now_utc``."""

    batch_id: str
    policy_key: str
    now_utc: datetime


@dataclass(frozen=True)
class EvaluateBatchWindowResultDto:
    """Window evaluation result governing immediate dispatch, deferral, or pre-window expiry."""

    decision: str
    reason_code: str
    detail: str
    next_open_utc: datetime | None = None
    window_closes_at_utc: datetime | None = None
    expires_at_utc: datetime | None = None


@dataclass(frozen=True)
class HesDispatchGroupDto:
    """Claim-Check metadata for one vendor HES group of eligible commands (zero inline IDs)."""

    hes_vendor: str
    hes_connection_id: str | None
    pending_count: int
    max_commands_per_min: int


@dataclass(frozen=True)
class PlanDispatchRequestDto:
    """Request to evaluate per-meter safety/billing/outage/relay eligibility and group by HES."""

    batch_id: str
    policy_key: str
    correlation_id: str
    now_utc: datetime


@dataclass(frozen=True)
class PlanDispatchResultDto:
    """Result of eligibility screening with Claim-Check HES vendor group counts."""

    groups: tuple[HesDispatchGroupDto, ...]
    eligible_count: int
    pre_terminal_count: int
    chunk_size: int = DEFAULT_HES_DISPATCH_CHUNK_SIZE


@dataclass(frozen=True)
class DispatchHesChunkRequestDto:
    """Claim-Check request to dispatch one bounded chunk of eligible commands to a single HES."""

    batch_id: str
    hes_vendor: str
    hes_connection_id: str | None
    correlation_id: str
    now_utc: datetime
    limit: int = DEFAULT_HES_DISPATCH_CHUNK_SIZE
    command_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class DispatchHesChunkResultDto:
    """Counts of synchronous terminal completions vs asynchronous in-flight commands."""

    sync_terminal_count: int
    async_dispatched_count: int
    failed_count: int
    processed_count: int = 0
    has_more: bool = False


@dataclass(frozen=True)
class ProcessSignalsBatchRequestDto:
    """Micro-batched Claim-Check signal processing request (<= 100 signals per activity)."""

    batch_id: str
    correlation_id: str
    hes_signals: tuple[HesCommandResultSignal, ...] = ()
    payment_signals: tuple[PaymentClearedSignal, ...] = ()
    now_utc: datetime | None = None


@dataclass(frozen=True)
class ProcessSignalsBatchResultDto:
    """Summary of signal transitions and authoritative remaining async command count."""

    processed_hes_signals: int
    processed_payment_signals: int
    remaining_async_count: int


@dataclass(frozen=True)
class FinalizeDisconnectBatchRequestDto:
    """Request to close remaining expired/cancelled commands, cancel HES if configured, and callback MDM."""

    batch_id: str
    policy_key: str
    correlation_id: str
    now_utc: datetime
    finalization_reason: FinalizationReason = FinalizationReason.TTL_EXPIRED
    cancel_reason: str | None = None


@dataclass(frozen=True)
class FinalizeDisconnectBatchResultDto:
    """Final batch counters and outbound MDM callback receipt metadata."""

    batch_id: str
    external_batch_id: str
    status: str
    total_count: int
    succeeded_count: int
    failed_count: int
    skipped_count: int
    blocked_count: int
    expired_count: int
    cancelled_count: int
    callback_delivered: bool
    callback_delivery_ledger_id: str | None = None
