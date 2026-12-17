"""Shared response DTOs for Unified Inbound Webhook Ingress."""

from __future__ import annotations

from dataclasses import dataclass

from webhooks import PayloadSemantic, WebhookDispatchMode


@dataclass(frozen=True)
class IngressAcceptedDto:
    """202 Accepted response for a verified, audited DATA or COMMAND ingress event."""

    raw_event_id: str
    correlation_id: str
    endpoint_slug: str
    event_name: str | None
    payload_semantic: PayloadSemantic
    dispatch_mode: WebhookDispatchMode
    target_ref: str
    sync_run_id: str | None = None
    workflow_id: str | None = None
    records_accepted: int = 0
    late_callback_recorded: bool = False
