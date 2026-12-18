"""Two-phase lease-based Temporal activity for scheduled Feeder/Transformer outage escalations."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from urllib.parse import quote

import structlog
from temporalio import activity

from energy.entities.models import (
    MeterEvent,
    MeterEventCategory,
    MeterEventRepositoryPort,
)
from energy.workflows.activities._errors import raise_for_domain_error
from energy.workflows.contracts import (
    ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES,
    OutageEscalationChunkResult,
    OutageEscalationSweepInput,
)
from energy.workflows.gateways.ports import OmsPublisherPort
from notification import (
    AlertCategory,
    NotificationDispatchTriggerPort,
    NotificationSeverity,
    build_notification_idempotency_key,
)
from temporal import ActivityQueueTarget, activity_tier

logger = structlog.get_logger(__name__)


def _escalation_group_key(record: MeterEvent) -> tuple[str, str | None, bool]:
    """Group outage meter events by feeder_id, else transformer_id, else single-meter key."""
    if record.feeder_id and record.feeder_id.strip():
        feeder = record.feeder_id.strip()
        return (f"feeder:{feeder}", feeder, True)
    if record.transformer_id and record.transformer_id.strip():
        xfmr = record.transformer_id.strip()
        return (f"xfmr:{xfmr}", xfmr, True)
    return (f"single:{record.id}", None, False)


def _escalation_idempotency_key(
    workflow_id: str, group_key: str, records: Sequence[MeterEvent]
) -> str:
    """Include deterministic canonical member-state digest bounded strictly <= 256 chars."""
    canonical_members = sorted(
        json.dumps(
            (
                r.id,
                r.severity.value,
                r.status.value,
                r.event_type_code or "",
                r.service_point_id or "",
                r.transformer_id or "",
                r.feeder_id or "",
                r.detected_at_utc.astimezone(UTC).isoformat(),
            ),
            separators=(",", ":"),
        )
        for r in records
    )
    member_digest = hashlib.sha256(",".join(canonical_members).encode("utf-8")).hexdigest()[:16]
    raw = f"oms:esc:{workflow_id}:{group_key}:{member_digest}"
    if len(raw) <= 256:
        return raw
    full_digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]
    return f"oms:esc:{group_key[:64]}:{member_digest}:{full_digest}"


class OutageEscalationActivities:
    """Hexagonal activity adapter for Flow 2 two-phase lease SKIP LOCKED outage escalation sweeps."""

    def __init__(
        self,
        *,
        meter_event_repo: MeterEventRepositoryPort,
        oms_publisher: OmsPublisherPort,
        notification_trigger: NotificationDispatchTriggerPort | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._meter_event_repo = meter_event_repo
        self._oms_publisher = oms_publisher
        self._notification_trigger = notification_trigger
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    @activity_tier(ActivityQueueTarget.CRITICAL)
    @activity.defn(name=ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES)
    async def sweep_overdue_open_outages(
        self, cmd: OutageEscalationSweepInput
    ) -> OutageEscalationChunkResult:
        """Two-phase escalation: lease claim -> per-group OMS publish -> confirm (release on fail)."""
        now_utc = self._clock()
        older_than_utc = now_utc - timedelta(seconds=cmd.escalation_threshold_seconds)
        lease_expires_at_utc = now_utc + timedelta(seconds=cmd.lease_seconds)
        default_wf_id = f"outage-escalation-sweep:{now_utc.isoformat()}"
        workflow_id = (
            (activity.info().workflow_id or default_wf_id)
            if activity.in_activity()
            else default_wf_id
        )

        claim_res = await self._meter_event_repo.claim_overdue_open_events(
            older_than_utc=older_than_utc,
            escalation_workflow_id=workflow_id,
            now_utc=now_utc,
            lease_expires_at_utc=lease_expires_at_utc,
            event_category=MeterEventCategory.OUTAGE,
            limit=cmd.batch_limit,
        )
        if claim_res.is_err:
            raise_for_domain_error(claim_res.unwrap_err())

        claimed = claim_res.unwrap()
        if not claimed:
            return OutageEscalationChunkResult(
                claimed_count=0,
                feeder_groups_escalated=0,
                single_outages_escalated=0,
            )

        grouped: dict[str, list[MeterEvent]] = defaultdict(list)
        cluster_refs: dict[str, str | None] = {}
        is_topology_group: dict[str, bool] = {}

        for record in claimed:
            group_key, cluster_ref, is_group = _escalation_group_key(record)
            grouped[group_key].append(record)
            cluster_refs[group_key] = cluster_ref
            is_topology_group[group_key] = is_group

        ordered_groups = sorted(grouped.items())
        feeder_groups = 0
        single_outages = 0

        for idx, (group_key, raw_records) in enumerate(ordered_groups):
            records = sorted(raw_records, key=lambda r: (r.external_event_id, r.id))
            if activity.in_activity():
                activity.heartbeat(f"group:{idx}/{len(ordered_groups)}")
            pub_res = await self._oms_publisher.publish_outages(
                tuple(records),
                idempotency_key=_escalation_idempotency_key(workflow_id, group_key, records),
                correlation_id=workflow_id,
                cluster_ref_id=cluster_refs[group_key],
            )
            if pub_res.is_err:
                pub_err = pub_res.unwrap_err()
                logger.error(
                    "outage_escalation_oms_publish_failed",
                    workflow_id=workflow_id,
                    correlation_id=workflow_id,
                    group_key=group_key,
                    error_code=pub_err.code,
                    error=pub_err.message,
                )
                unconfirmed_ids = [
                    rec.id for _, rem_records in ordered_groups[idx:] for rec in rem_records
                ]
                rel_res = await self._meter_event_repo.release_escalation_claim(
                    event_ids=unconfirmed_ids,
                    escalation_workflow_id=workflow_id,
                )
                if rel_res.is_err:
                    logger.error(
                        "outage_escalation_release_failed",
                        workflow_id=workflow_id,
                        correlation_id=workflow_id,
                        error_code=rel_res.unwrap_err().code,
                        error=rel_res.unwrap_err().message,
                    )
                raise_for_domain_error(pub_err)

            confirm_res = await self._meter_event_repo.confirm_escalated(
                event_ids=[r.id for r in records],
                escalation_workflow_id=workflow_id,
                escalated_at_utc=self._clock(),
            )
            if confirm_res.is_err:
                remaining_ids = [
                    rec.id for _, rem_records in ordered_groups[idx + 1 :] for rec in rem_records
                ]
                if remaining_ids:
                    rel_res = await self._meter_event_repo.release_escalation_claim(
                        event_ids=remaining_ids,
                        escalation_workflow_id=workflow_id,
                    )
                    if rel_res.is_err:
                        logger.error(
                            "outage_escalation_release_after_confirm_failed",
                            workflow_id=workflow_id,
                            correlation_id=workflow_id,
                            error_code=rel_res.unwrap_err().code,
                            error=rel_res.unwrap_err().message,
                        )
                raise_for_domain_error(confirm_res.unwrap_err())

            confirmed_count = confirm_res.unwrap()
            if confirmed_count > 0:
                if is_topology_group[group_key]:
                    feeder_groups += 1
                else:
                    single_outages += confirmed_count
                if self._notification_trigger is not None:
                    cluster_ref = cluster_refs[group_key]
                    dedup_key = f"outage-escalation:{group_key}"
                    is_transformer = group_key.startswith("xfmr:")
                    asset_label = "Transformer" if is_transformer else "Feeder"
                    deep_link = (
                        f"/explorer?entityKey=meter_events&q={quote(cluster_ref, safe='')}"
                        if cluster_ref and is_topology_group[group_key]
                        else (
                            f"/explorer/meter_events/{quote(records[0].id, safe='')}"
                            if len(records) == 1
                            else "/explorer?entityKey=meter_events"
                        )
                    )
                    dispatch_res = await self._notification_trigger.dispatch(
                        event_type="energy.outage.escalated",
                        category=AlertCategory.OUTAGE,
                        severity=NotificationSeverity.CRITICAL
                        if is_topology_group[group_key]
                        else NotificationSeverity.HIGH,
                        title=(
                            f"{asset_label} outage escalated: {cluster_ref} ({confirmed_count} meters)"
                            if cluster_ref
                            else f"Outage escalated ({confirmed_count} meter)"
                        ),
                        summary=(
                            f"Confirmed OMS escalation for {confirmed_count} overdue outage(s) "
                            f"under group '{group_key}'."
                        ),
                        dedup_key=dedup_key,
                        idempotency_key=build_notification_idempotency_key(
                            event_type="energy.outage.escalated",
                            dedup_key=dedup_key,
                            seed_token=workflow_id,
                        ),
                        source_service="energy.outage_escalation",
                        correlation_id=workflow_id,
                        deep_link_path=deep_link,
                        payload={
                            "group_key": group_key,
                            "cluster_ref": cluster_ref or "",
                            "confirmed_count": confirmed_count,
                        },
                    )
                    if dispatch_res.is_err:
                        logger.error(
                            "outage_escalation_notification_dispatch_failed",
                            workflow_id=workflow_id,
                            correlation_id=workflow_id,
                            group_key=group_key,
                            error_code=dispatch_res.unwrap_err().code,
                        )

        logger.info(
            "overdue_outages_escalated",
            workflow_id=workflow_id,
            correlation_id=workflow_id,
            claimed_count=len(claimed),
            feeder_groups_escalated=feeder_groups,
            single_outages_escalated=single_outages,
        )
        return OutageEscalationChunkResult(
            claimed_count=len(claimed),
            feeder_groups_escalated=feeder_groups,
            single_outages_escalated=single_outages,
        )
