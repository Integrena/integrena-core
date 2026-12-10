"""Two-phase lease-based Temporal activity for scheduled Feeder/Transformer outage escalations."""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta

import structlog
from temporalio import activity

from canonical import OutageRecord, OutageRepositoryPort
from connectors.ports import OmsPublisherPort
from energy.activities._errors import raise_for_domain_error
from energy.contracts import OutageEscalationChunkResult, OutageEscalationSweepInput
from temporal import ActivityQueueTarget, activity_tier

logger = structlog.get_logger(__name__)


def _escalation_group_key(record: OutageRecord) -> tuple[str, str | None, bool]:
    """Group outages by feeder_id, else transformer_id, else single-meter key."""
    if record.feeder_id and record.feeder_id.strip():
        feeder = record.feeder_id.strip()
        return (f"feeder:{feeder}", feeder, True)
    if record.transformer_id and record.transformer_id.strip():
        xfmr = record.transformer_id.strip()
        return (f"xfmr:{xfmr}", xfmr, True)
    return (f"single:{record.id}", None, False)


def _escalation_idempotency_key(
    workflow_id: str, group_key: str, records: Sequence[OutageRecord]
) -> str:
    """Include deterministic member-ID digest bounded strictly <= 256 chars."""
    member_digest = hashlib.sha256(",".join(sorted(r.id for r in records)).encode()).hexdigest()[
        :16
    ]
    raw = f"oms:esc:{workflow_id}:{group_key}:{member_digest}"
    if len(raw) <= 256:
        return raw
    full_digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]
    return f"oms:esc:{group_key[:64]}:{member_digest}:{full_digest}"


class StormEscalationActivities:
    """Hexagonal activity adapter for Flow 2 two-phase lease SKIP LOCKED outage escalation sweeps."""

    def __init__(
        self,
        *,
        outage_repo: OutageRepositoryPort,
        oms_publisher: OmsPublisherPort,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._outage_repo = outage_repo
        self._oms_publisher = oms_publisher
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    @activity_tier(ActivityQueueTarget.CRITICAL)
    @activity.defn(name="energy.sweep_overdue_open_outages")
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

        claim_res = await self._outage_repo.claim_overdue_open_outages(
            older_than_utc=older_than_utc,
            escalation_workflow_id=workflow_id,
            now_utc=now_utc,
            lease_expires_at_utc=lease_expires_at_utc,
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

        grouped: dict[str, list[OutageRecord]] = defaultdict(list)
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

        for idx, (group_key, records) in enumerate(ordered_groups):
            if activity.in_activity():
                activity.heartbeat(f"group:{idx}/{len(ordered_groups)}")
            pub_res = await self._oms_publisher.publish_outages(
                tuple(records),
                idempotency_key=_escalation_idempotency_key(workflow_id, group_key, records),
                correlation_id=workflow_id,
                cluster_ref_id=cluster_refs[group_key],
            )
            if pub_res.is_err:
                unconfirmed_ids = [
                    rec.id for _, rem_records in ordered_groups[idx:] for rec in rem_records
                ]
                rel_res = await self._outage_repo.release_escalation_claim(
                    outage_ids=unconfirmed_ids,
                    escalation_workflow_id=workflow_id,
                )
                if rel_res.is_err:
                    logger.error(
                        "storm_escalation_release_failed",
                        workflow_id=workflow_id,
                        error_code=rel_res.unwrap_err().code,
                        error=rel_res.unwrap_err().message,
                    )
                raise_for_domain_error(pub_res.unwrap_err())

            confirm_res = await self._outage_repo.confirm_escalated(
                outage_ids=[r.id for r in records],
                escalation_workflow_id=workflow_id,
                escalated_at_utc=self._clock(),
            )
            if confirm_res.is_err:
                remaining_ids = [
                    rec.id for _, rem_records in ordered_groups[idx + 1 :] for rec in rem_records
                ]
                if remaining_ids:
                    rel_res = await self._outage_repo.release_escalation_claim(
                        outage_ids=remaining_ids,
                        escalation_workflow_id=workflow_id,
                    )
                    if rel_res.is_err:
                        logger.error(
                            "storm_escalation_release_after_confirm_failed",
                            workflow_id=workflow_id,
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

        logger.info(
            "overdue_outages_escalated",
            workflow_id=workflow_id,
            claimed_count=len(claimed),
            feeder_groups_escalated=feeder_groups,
            single_outages_escalated=single_outages,
        )
        return OutageEscalationChunkResult(
            claimed_count=len(claimed),
            feeder_groups_escalated=feeder_groups,
            single_outages_escalated=single_outages,
        )
