"""Unit tests for EnergyPipelineMetricsProvider."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from connections import PipelineGraphSpec, PipelineStageNode
from energy.api.pipeline_metrics import EnergyPipelineMetricsProvider
from energy.catalog import default_energy_pipeline_specs
from energy.entities.models import OpsHealthMetricsSnapshot


@pytest.mark.unit
async def test_energy_pipeline_metrics_provider_maps_all_energy_pipelines() -> None:
    snapshot = OpsHealthMetricsSnapshot(
        raw_rows_24h=1000,
        valid_rows_24h=950,
        quarantined_rows_24h=50,
        duplicate_rows_24h=5,
        active_extraction_jobs=3,
        open_meter_events=4,
        escalated_meter_events=2,
        failed_deliveries_24h=7,
        open_outage_events=4,
        escalated_outage_events_24h=2,
        outage_events_24h=12,
    )

    async def _reader(_since: datetime) -> OpsHealthMetricsSnapshot:
        return snapshot

    provider = EnergyPipelineMetricsProvider(metrics_reader=_reader)
    stage_map = await provider.compute_stage_metrics(
        default_energy_pipeline_specs(),
        since_utc=datetime(2026, 12, 16, 12, 0, tzinfo=UTC),
    )
    ami = {s.stage_id: s for s in stage_map["ami_interval_ingest"]}
    assert ami["bronze"].processed_24h == 1000
    assert ami["pre_vee"].failed_24h == 50
    assert ami["egress"].failed_24h == 7

    mdm = {s.stage_id: s for s in stage_map["mdm_scheduled_extraction"]}
    assert mdm["hes_slices"].lag_count == 3
    assert mdm["mdm_deliver"].failed_24h == 7

    outage = {s.stage_id: s for s in stage_map["outage_feeder_escalation"]}
    assert outage["last_gasp"].processed_24h == 12
    assert outage["feeder_group"].lag_count == 4
    assert outage["oms_publish"].processed_24h == 2


@pytest.mark.unit
async def test_energy_pipeline_metrics_provider_ignores_non_energy_pipelines() -> None:
    calls = 0

    async def _reader(_since: datetime) -> OpsHealthMetricsSnapshot:
        nonlocal calls
        calls += 1
        return OpsHealthMetricsSnapshot(
            raw_rows_24h=0,
            valid_rows_24h=0,
            quarantined_rows_24h=0,
            active_extraction_jobs=0,
            open_meter_events=0,
            escalated_meter_events=0,
            failed_deliveries_24h=0,
        )

    provider = EnergyPipelineMetricsProvider(metrics_reader=_reader)
    other_spec = PipelineGraphSpec(
        pipeline_id="custom_other_pipeline",
        name="Other",
        stages=(PipelineStageNode(stage_id="in", label="In", kind="INGEST"),),
    )
    result = await provider.compute_stage_metrics(
        (other_spec,),
        since_utc=datetime(2026, 12, 16, 12, 0, tzinfo=UTC),
    )
    assert dict(result) == {}
    assert calls == 0


@pytest.mark.unit
def test_energy_pipeline_metrics_provider_requires_single_source() -> None:
    with pytest.raises(ValueError, match="requires exactly one"):
        EnergyPipelineMetricsProvider()
