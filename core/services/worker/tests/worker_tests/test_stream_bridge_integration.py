"""Narrow integration test verifying TemporalStreamBridge + InMemoryBatchConsumer end-to-end."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime

import pytest
from temporalio.testing import WorkflowEnvironment

from energy.entities.models import (
    GridTopology,
    HesVendor,
    MeterAsset,
    MeterAssetVeeSnapshot,
    MeterEvent,
    MeterEventCategory,
    MeterEventStatus,
    MeterLifecycleStatus,
    MeterTopologySnapshot,
)
from energy.manifest import ENERGY_PASSTHROUGH_MODULES, build_module
from energy.workflows.activities import OutageBatchActivities
from energy.workflows.contracts import (
    OUTAGE_TELEMETRY_TRIGGER_NAME,
    UtilityTopic,
)
from energy.workflows.definitions import OutageBatchWorkflow
from energy.workflows.gateways.ports import OutageAlertReceipt
from pubsub import InMemoryBatchConsumer, InMemoryEventBus, InMemoryMessagePublisher, PubSubEnvelope
from seedwork import DomainError, NotFoundError, Result
from temporal import WorkflowCatalog, build_critical_worker
from worker.stream_bridge import TemporalStreamBridge, build_temporal_client_dispatcher


class _MinimalMeterAssetRepo:
    def __init__(self, asset: MeterAsset, topology: GridTopology) -> None:
        self._asset = asset
        self._topology = topology

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
        return self._asset if meter_serial == self._asset.meter_serial else None

    async def get_current_by_serials(self, meter_serials: Sequence[str]) -> dict[str, MeterAsset]:
        return {s: self._asset for s in meter_serials if s == self._asset.meter_serial}

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        _ = at_utc
        return self._asset if meter_serial == self._asset.meter_serial else None

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        self._asset = asset
        return Result.ok(asset)

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]:
        _ = meter_serials
        return ()

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> dict[str, MeterTopologySnapshot]:
        found: dict[str, MeterTopologySnapshot] = {}
        for serial in meter_serials:
            if serial == self._asset.meter_serial:
                found[serial] = MeterTopologySnapshot(
                    meter_serial=serial,
                    service_point_code=self._asset.service_point_code,
                    feeder_id=self._topology.feeder_id,
                    transformer_id=self._topology.transformer_id,
                )
        return found


class _MinimalMeterEventRepo:
    def __init__(self) -> None:
        self.records: dict[str, MeterEvent] = {}

    async def get_by_external_id(self, external_event_id: str) -> MeterEvent | None:
        return self.records.get(external_event_id)

    async def list_open_event_meter_serials(
        self,
        meter_serials: Sequence[str],
        *,
        event_category: MeterEventCategory | None = None,
    ) -> frozenset[str]:
        targets = {s.strip() for s in meter_serials if s.strip()}
        return frozenset(
            rec.meter_serial
            for rec in self.records.values()
            if rec.meter_serial in targets
            and rec.status is not MeterEventStatus.RESOLVED
            and (event_category is None or rec.event_category is event_category)
        )

    async def bulk_upsert(
        self, records: Sequence[MeterEvent]
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        for rec in records:
            self.records[rec.external_event_id] = rec
        return Result.ok(tuple(records))

    async def claim_overdue_open_events(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        event_category: MeterEventCategory | None = None,
        limit: int = 500,
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        _ = (
            older_than_utc,
            escalation_workflow_id,
            now_utc,
            lease_expires_at_utc,
            event_category,
            limit,
        )
        return Result.ok(())

    async def confirm_escalated(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        _ = (event_ids, escalation_workflow_id, escalated_at_utc)
        return Result.ok(0)

    async def release_escalation_claim(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]:
        _ = (event_ids, escalation_workflow_id)
        return Result.ok(0)

    async def mark_resolved(
        self,
        *,
        external_event_id: str,
        resolved_at_utc: datetime,
    ) -> Result[MeterEvent, DomainError]:
        _ = resolved_at_utc
        rec = self.records.get(external_event_id)
        if rec is None:
            return Result.fail(NotFoundError(code="METER_EVENT_NOT_FOUND", message="missing"))
        return Result.ok(rec)


class _StubOmsPublisher:
    def __init__(self) -> None:
        self.published: list[tuple[str, str | None, tuple[MeterEvent, ...]]] = []

    @property
    def target_system(self) -> str:
        return "oms"

    async def publish_outages(
        self,
        outages: tuple[MeterEvent, ...],
        *,
        idempotency_key: str,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        _ = correlation_id
        self.published.append((idempotency_key, cluster_ref_id, outages))
        return Result.ok(
            OutageAlertReceipt(
                delivery_ledger_id=f"dlv-{idempotency_key[:8]}",
                idempotency_key=idempotency_key,
                external_ack_id=f"oms-{idempotency_key[:8]}",
                target_system="oms",
                published_count=len(outages),
            )
        )


@pytest.mark.asyncio
@pytest.mark.narrow_integration
async def test_stream_bridge_routes_valid_outages_dlqs_corrupt_messages() -> None:
    asset = MeterAsset.create(
        meter_serial="M-100",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2026, 1, 1, tzinfo=UTC),
        service_point_code="SP-10",
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
    ).unwrap()
    topology = GridTopology.create(
        service_point_code="SP-10",
        feeder_id="FDR-ALPHA",
        transformer_id="TX-10",
    ).unwrap()
    meter_event_repo = _MinimalMeterEventRepo()
    oms = _StubOmsPublisher()
    activities = OutageBatchActivities(
        meter_asset_repo=_MinimalMeterAssetRepo(asset, topology),
        meter_event_repo=meter_event_repo,
        oms_publisher=oms,
    )
    catalog = WorkflowCatalog.from_workflows((OutageBatchWorkflow,))
    trigger_spec = next(
        t for t in build_module().stream_triggers if t.trigger_name == OUTAGE_TELEMETRY_TRIGGER_NAME
    )

    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    valid_bytes = json.dumps(
        {
            "external_outage_id": "out-bridge-100",
            "meter_serial": "M-100",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "FEEDER",
        }
    ).encode("utf-8")
    await pub.publish_batch(
        f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        [
            PubSubEnvelope.create(
                event_type="outage.last_gasp", payload_bytes=valid_bytes, partition_key="M-100"
            ).unwrap(),
            PubSubEnvelope.create(
                event_type="outage.last_gasp", payload_bytes=b"{bad-json", partition_key="M-BAD"
            ).unwrap(),
        ],
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_critical_worker(
            client=env.client,
            workflow_catalog=catalog,
            activity_handlers=(activities,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        bridge = TemporalStreamBridge(
            trigger=trigger_spec,
            dispatch_workflow=build_temporal_client_dispatcher(env.client, trigger_spec),
        )
        consumer = InMemoryBatchConsumer(
            bus,
            source_uri=f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
            group_id=trigger_spec.consumer_group,
            handler=bridge.handle_batch,
            dlq_publisher=pub,
        )
        await consumer.start()
        async with worker:
            consumed = (await consumer.consume_once()).unwrap()

    assert consumed == 2
    assert "out-bridge-100" in meter_event_repo.records
    assert oms.published[0][1] == "FDR-ALPHA"
    assert len(bus.topic_messages(f"{UtilityTopic.OUTAGES_REALTIME.value}.dlq")) == 1
