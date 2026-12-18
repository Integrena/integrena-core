"""Energy-vertical originating workflow ID resolver for outbound Delivery Ledger entries."""

from __future__ import annotations

from delivery_ledger import DeliveryLedgerEntry
from energy.entities.models import DeliverySourceRefType
from http_api import DeliveryWorkflowIdResolverPort

_DIRECT_WORKFLOW_ID_PREFIXES: tuple[str, ...] = (
    "stream-",
    "outage-esc:",
    "outage-escalation-sweep:",
    "sched:",
    "cmd:",
    "sync:",
    "replay:",
    "wf-replay-",
    "wf-slice-replay-",
    "wf-quarantine-reprocess-",
    "mdm-extract:",
)


class EnergyDeliveryWorkflowIdResolver(DeliveryWorkflowIdResolverPort):
    """Derives originating Temporal workflow IDs for Energy meter-event OMS deliveries."""

    def derive_workflow_id(self, entry: DeliveryLedgerEntry) -> str | None:
        corr = entry.correlation_id.strip() if entry.correlation_id else ""
        if not corr:
            return None
        if entry.source_ref_type not in (
            DeliverySourceRefType.METER_EVENT,
            DeliverySourceRefType.METER_EVENT_CLUSTER,
        ):
            return None
        if entry.idempotency_key.startswith("oms:esc:") or corr.startswith(
            _DIRECT_WORKFLOW_ID_PREFIXES
        ):
            return corr
        return f"stream-outage_telemetry-{corr}"
