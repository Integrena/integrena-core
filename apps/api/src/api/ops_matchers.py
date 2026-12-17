"""Pure, DB-agnostic delivery matchers and workflow correlation/batch record extractors."""

from __future__ import annotations

from enum import StrEnum

from api.ports import DataExplorerEntityKey, WorkflowPipelineBatchRecord
from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry
from energy_canonical import DeliverySourceRefType, MeterEventStatus

MAX_WORKFLOW_BATCH_RECORDS = 200
WORKFLOW_PREFIX_STREAM = "stream-"
WORKFLOW_PREFIX_SYNC = "sync:"
OUTAGE_WORKFLOW_TOKEN = "Outage"


class WorkflowRecordDeliveryStatus(StrEnum):
    """Display status fallback for workflow pipeline batch records."""

    UNKNOWN = "UNKNOWN"
    SKIPPED = "SKIPPED"
    PENDING = "PENDING"


def delivery_contains_meter_event(
    delivery: DeliveryLedgerEntry,
    *,
    event_id: str,
    external_event_id: str,
) -> bool:
    """Return True if a delivery ledger entry explicitly delivered this meter event (fail-closed)."""
    if delivery.source_ref_type == DeliverySourceRefType.METER_EVENT:
        return delivery.source_ref_id in (event_id, external_event_id)
    if delivery.source_ref_type != DeliverySourceRefType.METER_EVENT_CLUSTER:
        return False
    payload = delivery.request_payload_json
    if not isinstance(payload, dict):
        return False
    outages_list = payload.get("outages")
    if not isinstance(outages_list, list):
        return False
    for item in outages_list:
        if not isinstance(item, dict):
            continue
        if item.get("outageId") == event_id or item.get("externalOutageId") == external_event_id:
            return True
    return False


def delivery_contains_device_command(
    delivery: DeliveryLedgerEntry,
    *,
    command_id: str,
    external_command_id: str,
    hes_delivery_ledger_id: str | None,
    mdm_callback_delivery_id: str | None,
) -> bool:
    """Return True only if a delivery ledger entry explicitly targeted this meter command (fail-closed)."""
    if delivery.id in (hes_delivery_ledger_id, mdm_callback_delivery_id):
        return True
    payload = delivery.request_payload_json
    if not isinstance(payload, dict):
        return False
    if (
        payload.get("command_id") == command_id
        or payload.get("external_command_id") == external_command_id
    ):
        return True
    cmds_list = payload.get("commands")
    if isinstance(cmds_list, list):
        for item in cmds_list:
            if not isinstance(item, dict):
                continue
            if (
                item.get("command_id") == command_id
                or item.get("external_command_id") == external_command_id
            ):
                return True
    return False


def extract_workflow_correlation_id(workflow_id: str) -> str:
    """Derive the domain batch/run correlation ID from a Temporal workflow ID."""
    clean = workflow_id.strip()
    if clean.startswith(WORKFLOW_PREFIX_STREAM):
        parts = clean.split("-", 2)
        if len(parts) == 3 and parts[2].strip():
            return parts[2].strip()
    if clean.startswith(WORKFLOW_PREFIX_SYNC):
        parts = clean.split(":")
        if len(parts) >= 4 and parts[3].strip():
            return parts[3].strip()
    return clean


def extract_workflow_batch_records(
    *,
    deliveries: tuple[DeliveryLedgerEntry, ...],
    raw_event: RawEventAudit | None,
    workflow_type: str,
) -> tuple[WorkflowPipelineBatchRecord, ...]:
    """Extract normalized batch records linked to one workflow run for drill-down inspection."""
    records: list[WorkflowPipelineBatchRecord] = []
    seen_ids: set[str] = set()

    for dlv in deliveries:
        payload = dlv.request_payload_json
        if not isinstance(payload, dict):
            continue
        raw_outages = payload.get("outages")
        if not isinstance(raw_outages, list):
            continue
        for item in raw_outages:
            if not isinstance(item, dict):
                continue
            out_id = str(item.get("outageId") or "").strip()
            ext_id = str(item.get("externalOutageId") or "").strip()
            rec_id = out_id or ext_id
            if not rec_id or rec_id in seen_ids:
                continue
            seen_ids.add(rec_id)
            meter = str(item.get("meterSerial") or "").strip() or None
            feeder = str(item.get("feederId") or "").strip()
            xfmr = str(item.get("transformerId") or "").strip()
            sev = str(item.get("severity") or "").strip()
            summary_parts = [p for p in (sev, feeder, xfmr) if p]
            records.append(
                WorkflowPipelineBatchRecord(
                    entity_key=DataExplorerEntityKey.METER_EVENTS.value,
                    record_id=rec_id,
                    display_key=ext_id or rec_id,
                    secondary_key=meter,
                    summary=" · ".join(summary_parts) if summary_parts else None,
                    status=str(item.get("status") or "").strip() or None,
                    delivery_status=dlv.status.value,
                )
            )
            if len(records) >= MAX_WORKFLOW_BATCH_RECORDS:
                return tuple(records)

    if not records and raw_event is not None and isinstance(raw_event.request_payload_json, dict):
        raw_events = raw_event.request_payload_json.get("events")
        if isinstance(raw_events, list) and OUTAGE_WORKFLOW_TOKEN in workflow_type:
            for item in raw_events:
                if not isinstance(item, dict):
                    continue
                ext_id = str(item.get("externalEventId") or "").strip()
                if not ext_id or ext_id in seen_ids:
                    continue
                seen_ids.add(ext_id)
                meter = str(item.get("meterSerial") or "").strip() or None
                feeder = str(item.get("feederId") or "").strip()
                sev = str(item.get("severity") or "").strip()
                summary_parts = [p for p in (sev, feeder) if p]
                records.append(
                    WorkflowPipelineBatchRecord(
                        entity_key=DataExplorerEntityKey.METER_EVENTS.value,
                        record_id=ext_id,
                        display_key=ext_id,
                        secondary_key=meter,
                        summary=" · ".join(summary_parts) if summary_parts else None,
                        status=MeterEventStatus.OPEN.value,
                        delivery_status=None,
                    )
                )
                if len(records) >= MAX_WORKFLOW_BATCH_RECORDS:
                    break

    return tuple(records)


__all__ = [
    "MAX_WORKFLOW_BATCH_RECORDS",
    "OUTAGE_WORKFLOW_TOKEN",
    "WORKFLOW_PREFIX_STREAM",
    "WORKFLOW_PREFIX_SYNC",
    "WorkflowRecordDeliveryStatus",
    "delivery_contains_device_command",
    "delivery_contains_meter_event",
    "extract_workflow_batch_records",
    "extract_workflow_correlation_id",
]
