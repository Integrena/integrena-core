"""E2E and unit tests for Outage Burst Benchmark, PG-Parity Stores, and Golden Temporal Replay Gate."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from delivery_ledger import (
    DeliveryClaimOutcome,
    DeliveryLedgerEntry,
    DeliveryTransport,
)
from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    DeliverySourceRefType,
    GemEntityType,
    HesVendor,
    InboundMeterEvent,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from entity_map import GlobalEntityMapEntry
from simulators.common import MeterFleetSpec, build_meter_fleet
from simulators.outage_burst_bench import (
    InMemoryBatchManifestStore,
    InMemoryDeliveryLedgerStore,
    InMemoryGlobalEntityMapStore,
    InMemoryMeterAssetStore,
    InMemoryMeterEventStore,
    OutageBurstBenchmarkRunner,
    OutageBurstConfig,
    OutageBurstPreset,
    OutageBurstReport,
)
from simulators.outage_burst_bench.cli import main as bench_cli_main
from simulators.replay_gate import (
    ENERGY_WORKFLOW_TYPE_NAMES,
    ReplayGateCase,
    verify_energy_workflow_histories,
    verify_history_directory,
)
from simulators.replay_gate.cli import main as replay_gate_cli_main

_GOLDEN_HISTORIES_DIR = Path(__file__).resolve().parents[2] / "fixtures" / "temporal_histories"


@pytest.mark.e2e
async def test_outage_burst_benchmark_certifies_streaming_bulkheads_sla_3way_crash() -> None:
    cfg = OutageBurstConfig(
        outage_event_count=1_000,
        outage_feeder_count=25,
        outage_batch_size=250,
        outage_poison_pill_count=5,
        outage_duplicate_count=20,
        ami_meter_count=25,
        ami_meters_per_batch=10,
        ami_intervals_per_meter=96,
        ami_corrupt_rows=5,
        ami_unknown_meter_rows=5,
        ami_negative_non_solar_rows=3,
        outage_sla_p99_ms=5_000.0,
        verify_crash_recovery=True,
    )
    report: OutageBurstReport = await OutageBurstBenchmarkRunner(cfg).run()

    assert report.sla_passed is True, f"SLA failed: {report.failure_reasons}"
    assert report.outage_unique_persisted == 1_000
    assert 1_000 <= report.outage_oms_delivered <= 1_020
    assert report.outage_poison_pills_dlq == 5
    assert report.outage_e2e_latency_p99_ms < 5_000.0
    assert report.ami_batches_processed == 3
    assert report.ami_zero_loss_verified is True
    assert report.ami_quarantined_rows == 13
    assert report.ami_raw_rows == 2_413
    assert report.crash_recovery_verified is True
    assert report.peak_rss_mb > 0.0
    assert report.baseline_rss_mb > 0.0
    as_json = report.to_json_dict()
    assert as_json["sla_passed"] is True


@pytest.mark.e2e
def test_outage_burst_cli_writes_certified_json_report_creates_parents(tmp_path: Path) -> None:
    out_file = tmp_path / "nested" / "outage_report.json"
    exit_code = bench_cli_main(
        [
            "--preset",
            "ci",
            "--outage-events",
            "150",
            "--ami-meters",
            "5",
            "--ami-meters-per-batch",
            "3",
            "--output-json",
            str(out_file),
        ]
    )
    assert exit_code == 0
    data = json.loads(out_file.read_text(encoding="utf-8"))
    assert data["sla_passed"] is True
    assert data["outage_burst"]["unique_outages_persisted"] == 150
    assert data["ami_backfill"]["batches_processed"] == 2


@pytest.mark.unit
def test_outage_burst_config_presets_match_scale_targets() -> None:
    assert OutageBurstConfig.for_preset(OutageBurstPreset.FULL_BURST).outage_event_count == 500_000
    assert (
        OutageBurstConfig.for_preset(OutageBurstPreset.TEN_MILLION_SCALE).ami_meter_count == 25_000
    )


@pytest.mark.unit
def test_outage_burst_config_rejects_invalid_numeric_bounds() -> None:
    with pytest.raises(ValueError, match="outage_event_count"):
        OutageBurstConfig(outage_event_count=0)
    with pytest.raises(ValueError, match="outage_feeder_count"):
        OutageBurstConfig(outage_feeder_count=True)
    with pytest.raises(ValueError, match="outage_batch_size"):
        OutageBurstConfig(outage_batch_size=0)
    with pytest.raises(ValueError, match="ami_meter_count"):
        OutageBurstConfig(ami_meter_count=0)
    with pytest.raises(ValueError, match="ami_meters_per_batch"):
        OutageBurstConfig(ami_meters_per_batch=0)
    with pytest.raises(ValueError, match="ami_intervals_per_meter"):
        OutageBurstConfig(ami_intervals_per_meter=0)
    with pytest.raises(ValueError, match="outage_sla_p99_ms"):
        OutageBurstConfig(outage_sla_p99_ms=float("nan"))
    with pytest.raises(ValueError, match="max_peak_ram_mb"):
        OutageBurstConfig(max_peak_ram_mb=-1.0)


@pytest.mark.unit
async def test_in_memory_meter_asset_store_enforces_scd2_keyset_pagination() -> None:
    t1 = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    assets = build_meter_fleet(MeterFleetSpec(meter_count=3, effective_from_utc=t1))
    meter_store = InMemoryMeterAssetStore(assets)

    bad_v2 = MeterAsset.create(
        meter_serial=assets[0].meter_serial,
        model_code="E650-V2",
        iana_timezone="America/Chicago",
        effective_from_utc=t1,
    ).unwrap()
    assert (await meter_store.upsert_scd2(bad_v2)).unwrap_err().code == "INVALID_SCD2_TRANSITION"
    assert (
        await meter_store.upsert_scd2(assets[0])
    ).unwrap_err().code == "DUPLICATE_METER_ASSET_ID"

    v2 = MeterAsset.create(
        meter_serial=assets[0].meter_serial,
        model_code="E650-V2",
        iana_timezone="America/Chicago",
        effective_from_utc=t2,
    ).unwrap()
    assert (await meter_store.upsert_scd2(v2)).is_ok
    hist = await meter_store.get_effective_at(
        assets[0].meter_serial, datetime(2026, 3, 1, tzinfo=UTC)
    )
    assert hist is not None and hist.model_code == assets[0].model_code

    snaps = await meter_store.list_vee_snapshots_by_serials([a.meter_serial for a in assets])
    assert len(snaps) == 4  # 2 SCD-2 versions for asset 0 + 1 each for assets 1, 2
    topo = await meter_store.get_current_topology_by_serials([a.meter_serial for a in assets])
    assert set(topo.keys()) == {a.meter_serial for a in assets}


@pytest.mark.unit
async def test_in_memory_meter_event_store_enforces_lease_fencing_pg_error_codes() -> None:
    t1 = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    t3 = datetime(2026, 6, 1, 1, 0, tzinfo=UTC)
    naive = datetime(2026, 6, 1, 0, 0)
    store = InMemoryMeterEventStore()

    rec = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="OUT-LEASE-1",
            meter_serial="MTR-1",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            event_category=MeterEventCategory.OUTAGE,
            detected_at_utc=t1,
            severity=MeterEventSeverity.SINGLE_METER,
            feeder_id="FDR-001",
        )
    ).unwrap()
    (await store.bulk_upsert((rec,))).unwrap()

    # PG error-code parity checks
    assert (
        await store.claim_overdue_open_events(
            older_than_utc=t2,
            escalation_workflow_id="  ",
            now_utc=t2,
            lease_expires_at_utc=t3,
        )
    ).unwrap_err().code == "INVALID_ESCALATION_WORKFLOW_ID"
    assert (
        await store.claim_overdue_open_events(
            older_than_utc=naive,
            escalation_workflow_id="wf-1",
            now_utc=t2,
            lease_expires_at_utc=t3,
        )
    ).unwrap_err().code == "NAIVE_TIMESTAMP"
    assert (
        await store.claim_overdue_open_events(
            older_than_utc=t2,
            escalation_workflow_id="wf-1",
            now_utc=t2,
            lease_expires_at_utc=t3,
            limit=0,
        )
    ).unwrap_err().code == "INVALID_LIMIT"
    assert (
        await store.claim_overdue_open_events(
            older_than_utc=t2,
            escalation_workflow_id="wf-1",
            now_utc=t2,
            lease_expires_at_utc=t2,
        )
    ).unwrap_err().code == "INVALID_ESCALATION_LEASE"

    claimed = (
        await store.claim_overdue_open_events(
            older_than_utc=t2,
            escalation_workflow_id="wf-esc-1",
            now_utc=t2,
            lease_expires_at_utc=t2 + timedelta(minutes=10),
            event_category=MeterEventCategory.OUTAGE,
        )
    ).unwrap()
    assert len(claimed) == 1
    assert claimed[0].status is MeterEventStatus.ESCALATING

    # ESCALATING -> RESOLVED clears escalation_group_workflow_id when escalated_at_utc is None
    resolved_from_esc = (
        await store.mark_resolved(external_event_id="OUT-LEASE-1", resolved_at_utc=t2)
    ).unwrap()
    assert resolved_from_esc.status is MeterEventStatus.RESOLVED
    assert resolved_from_esc.escalation_group_workflow_id is None
    assert resolved_from_esc.escalation_lease_expires_at_utc is None

    # Idempotent RESOLVED short-circuits before timestamp order check
    idempotent = (
        await store.mark_resolved(
            external_event_id="OUT-LEASE-1", resolved_at_utc=t1 - timedelta(hours=1)
        )
    ).unwrap()
    assert idempotent.resolved_at_utc == t2
    assert (
        await store.mark_resolved(external_event_id="  ", resolved_at_utc=t2)
    ).unwrap_err().code == "INVALID_EXTERNAL_EVENT_ID"
    assert (
        await store.mark_resolved(external_event_id="OUT-MISSING", resolved_at_utc=t2)
    ).unwrap_err().code == "METER_EVENT_NOT_FOUND"

    # Cross-category identity collision rejected & category-scoped queries isolate TAMPER vs OUTAGE
    tamper = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="TAMPER-1",
            meter_serial="MTR-TAMPER",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            event_category=MeterEventCategory.TAMPER,
            detected_at_utc=t1,
            severity=MeterEventSeverity.SINGLE_METER,
            details_json={"cover_removed": True},
        )
    ).unwrap()
    (await store.bulk_upsert((tamper,))).unwrap()
    assert (
        await store.list_open_event_meter_serials(
            ("MTR-TAMPER",), event_category=MeterEventCategory.OUTAGE
        )
        == frozenset()
    )
    assert await store.list_open_event_meter_serials(
        ("MTR-TAMPER",), event_category=MeterEventCategory.TAMPER
    ) == frozenset({"MTR-TAMPER"})
    collision = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="TAMPER-1",
            meter_serial="MTR-TAMPER",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            event_category=MeterEventCategory.OUTAGE,
            detected_at_utc=t1,
            severity=MeterEventSeverity.FEEDER,
        )
    ).unwrap()
    assert (
        await store.bulk_upsert((collision,))
    ).unwrap_err().code == "METER_EVENT_IDENTITY_CONFLICT"

    # RESOLVED record remains immutable across subsequent bulk_upsert replays
    late_replay = MeterEvent.create(
        external_event_id="OUT-LEASE-1",
        meter_serial="MTR-1",
        hes_vendor=HesVendor.LANDIS_GYR.value,
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.FEEDER,
        detected_at_utc=t1 - timedelta(minutes=5),
        details_json={"mutated": True},
    ).unwrap()
    replayed = (await store.bulk_upsert((late_replay,))).unwrap()
    assert replayed[0].status is MeterEventStatus.RESOLVED
    assert replayed[0].severity is MeterEventSeverity.SINGLE_METER
    assert replayed[0].details_json is None

    # confirm_escalated enforces workflow fencing and clamps backward clock skew
    skew_ev = MeterEvent.create(
        external_event_id="OUT-SKEW-MEM-1",
        meter_serial="MTR-SKEW-MEM",
        hes_vendor=HesVendor.LANDIS_GYR.value,
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        detected_at_utc=t2,
    ).unwrap()
    (await store.bulk_upsert((skew_ev,))).unwrap()
    leased_skew = (
        await store.claim_overdue_open_events(
            older_than_utc=t2,
            escalation_workflow_id="wf-mem-skew",
            now_utc=t2,
            lease_expires_at_utc=t3,
            event_category=MeterEventCategory.OUTAGE,
        )
    ).unwrap()
    assert (
        await store.confirm_escalated(
            event_ids=(leased_skew[0].id,),
            escalation_workflow_id="wf-other",
            escalated_at_utc=t3,
        )
    ).unwrap() == 0
    assert (
        await store.confirm_escalated(
            event_ids=(leased_skew[0].id,),
            escalation_workflow_id="wf-mem-skew",
            escalated_at_utc=t2 - timedelta(seconds=2),
        )
    ).unwrap() == 1
    confirmed_skew = await store.get_by_external_id("OUT-SKEW-MEM-1")
    assert confirmed_skew is not None
    assert confirmed_skew.status is MeterEventStatus.ESCALATED
    assert confirmed_skew.escalated_at_utc == t2


@pytest.mark.unit
async def test_in_memory_delivery_ledger_store_enforces_pg_fencing_compact_invariant() -> None:
    t2 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    t3 = t2 + timedelta(seconds=10)
    ledger = InMemoryDeliveryLedgerStore(retain_request_payload_json=False)
    dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key="dlv:fence:1",
        target_system="oracle_mdm",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id="bat_1",
        payload_sha256="a" * 64,
        record_count=1,
        created_at_utc=t2,
        lease_seconds=60,
        request_payload_json={"batch": "bat_1"},
    ).unwrap()

    claimed = (await ledger.claim_in_flight(dlv, now_utc=t2)).unwrap()
    assert claimed.outcome is DeliveryClaimOutcome.CLAIMED_NEW
    # Compact mode keeps a valid non-None payload reference when outbound_payload_uri is None
    assert claimed.entry.request_payload_json is not None

    # Active lease returns ALREADY_IN_FLIGHT; expired lease returns STALE_IN_FLIGHT
    assert (
        await ledger.claim_in_flight(dlv, now_utc=t3)
    ).unwrap().outcome is DeliveryClaimOutcome.ALREADY_IN_FLIGHT
    assert (
        await ledger.claim_in_flight(dlv, now_utc=t2 + timedelta(seconds=120))
    ).unwrap().outcome is DeliveryClaimOutcome.STALE_IN_FLIGHT_REQUIRES_RECONCILIATION

    # Payload mismatch rejected
    diff_sha = replace(dlv, payload_sha256="f" * 64)
    assert (
        await ledger.claim_in_flight(diff_sha, now_utc=t3)
    ).unwrap_err().code == "IDEMPOTENCY_KEY_PAYLOAD_MISMATCH"

    # update_final rejects IN_FLIGHT and stale attempt_count
    assert (await ledger.update_final(dlv)).unwrap_err().code == "INVALID_DELIVERY_TRANSITION"
    failed_entry = claimed.entry.mark_failed(
        error_code="ERR", error_detail="boom", failed_at_utc=t3
    ).unwrap()
    assert (
        await ledger.update_final(replace(failed_entry, attempt_count=99))
    ).unwrap_err().code == "STALE_DELIVERY_ATTEMPT"
    (await ledger.update_final(failed_entry)).unwrap()

    # Reclaim after failure succeeds with monotonic attempt_count=2
    reclaimed = (await ledger.claim_in_flight(dlv, now_utc=t3 + timedelta(seconds=5))).unwrap()
    assert reclaimed.outcome is DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE
    assert reclaimed.entry.attempt_count == 2

    # Delivered entry is immutable
    delivered = reclaimed.entry.mark_delivered(
        http_status_code=202, external_ack_id="ack-1", delivered_at_utc=t3 + timedelta(seconds=6)
    ).unwrap()
    (await ledger.update_final(delivered)).unwrap()
    assert (await ledger.update_final(delivered)).unwrap_err().code == "DELIVERY_ALREADY_FINALIZED"


@pytest.mark.unit
async def test_in_memory_batch_manifest_store_enforces_lifecycle_zero_loss() -> None:
    t1 = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    store = InMemoryBatchManifestStore()
    bm = BatchManifest.received(
        hes_vendor=HesVendor.LANDIS_GYR.value,
        hes_endpoint_key="hes-1",
        bronze_uri="file:///tmp/b.csv",
        bronze_sha256="b" * 64,
        bronze_bytes=10,
        raw_row_count=0,
        received_at_utc=t1,
        batch_id="bat_m1",
    ).unwrap()
    (await store.save(bm)).unwrap()

    dup_sha = replace(bm, id="bat_m2")
    assert (await store.save(dup_sha)).unwrap_err().code == "DUPLICATE_BRONZE_FILE"
    diff_sha = replace(bm, bronze_sha256="c" * 64)
    assert (await store.save(diff_sha)).unwrap_err().code == "BATCH_ID_CONFLICT"
    neg_counts = replace(bm, raw_row_count=-1)
    assert (await store.save(neg_counts)).unwrap_err().code == "INVALID_BATCH_METRICS"
    unbalanced = replace(bm, status=BatchStatus.NORMALIZED, raw_row_count=5, valid_row_count=3)
    assert (await store.save(unbalanced)).unwrap_err().code == "ZERO_LOSS_RECONCILIATION_MISMATCH"

    normalized = replace(bm, status=BatchStatus.NORMALIZED, raw_row_count=5, valid_row_count=5)
    (await store.save(normalized)).unwrap()
    # NORMALIZED -> FAILED is illegal; NORMALIZED -> DELIVERED freezes metrics
    assert (
        await store.save(replace(normalized, status=BatchStatus.FAILED))
    ).unwrap_err().code == "ILLEGAL_BATCH_TRANSITION"
    delivered = (
        await store.save(
            replace(
                normalized, status=BatchStatus.DELIVERED, raw_row_count=999, valid_row_count=999
            )
        )
    ).unwrap()
    assert delivered.status is BatchStatus.DELIVERED
    assert delivered.raw_row_count == 5
    # DELIVERED is terminal
    assert (
        await store.save(replace(delivered, status=BatchStatus.DELIVERED))
    ).unwrap_err().code == "ILLEGAL_BATCH_TRANSITION"


@pytest.mark.unit
async def test_in_memory_gem_store_enforces_immutability_trimmed_conflict_guard() -> None:
    t1 = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    gem = InMemoryGlobalEntityMapStore()
    e1 = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_POINT,
        canonical_id="SP-1",
        external_system="sap_isu",
        external_id="INST-1",
        now_utc=t1,
        last_synced_hash="c" * 64,
        last_synced_at_utc=t1,
    ).unwrap()
    e2 = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_POINT,
        canonical_id="SP-2",
        external_system="sap_isu",
        external_id="INST-2",
        now_utc=t1,
    ).unwrap()
    (await gem.upsert(e1)).unwrap()
    (await gem.upsert(e2)).unwrap()

    # Upsert without hash preserves existing last_synced_hash
    no_hash = replace(e1, last_synced_hash=None, last_synced_at_utc=None, updated_at_utc=t2)
    preserved = (await gem.upsert(no_hash)).unwrap()
    assert preserved.last_synced_hash == "c" * 64

    # Whitespace-padded reassignment colliding with SP-2's INST-2 MUST fail with GEM_CONFLICT
    conflict_res = await gem.reassign_external_id(
        entity_type=GemEntityType.SERVICE_POINT,
        canonical_id="SP-1",
        external_system="sap_isu",
        new_external_id=" INST-2 ",
        updated_at_utc=t2,
    )
    assert conflict_res.unwrap_err().code == "GEM_CONFLICT"

    reassigned = (
        await gem.reassign_external_id(
            entity_type=GemEntityType.SERVICE_POINT,
            canonical_id="SP-1",
            external_system="sap_isu",
            new_external_id="INST-3",
            updated_at_utc=t2,
        )
    ).unwrap()
    assert reassigned.external_id == "INST-3"
    assert reassigned.last_synced_hash is None
    assert (
        await gem.reassign_external_id(
            entity_type=GemEntityType.SERVICE_POINT,
            canonical_id="SP-MISSING",
            external_system="sap_isu",
            new_external_id="INST-9",
            updated_at_utc=t2,
        )
    ).unwrap_err().code == "GEM_NOT_FOUND"


@pytest.mark.e2e
async def test_golden_temporal_replay_gate_covers_all_energy_workflows() -> None:
    report = (
        await verify_history_directory(_GOLDEN_HISTORIES_DIR, require_all_workflows=True)
    ).unwrap()
    assert report.all_passed is True, f"Golden replay failures: {report.to_json_dict()}"
    assert report.missing_workflow_types == ()
    assert report.covered_workflow_types == set(ENERGY_WORKFLOW_TYPE_NAMES.values())


@pytest.mark.unit
async def test_temporal_replay_gate_rejects_malformed_duplicate_unreadable_inputs(
    tmp_path: Path,
) -> None:
    bad_report = (
        await verify_energy_workflow_histories(
            (ReplayGateCase(workflow_id="bad-wf", history_json="{not-valid-history"),),
            require_all_workflows=True,
        )
    ).unwrap()
    assert bad_report.all_passed is False
    assert len(bad_report.failed_outcomes) == 1
    assert len(bad_report.missing_workflow_types) == len(ENERGY_WORKFLOW_TYPE_NAMES)

    assert (
        await verify_energy_workflow_histories(())
    ).unwrap_err().code == "EMPTY_REPLAY_GATE_CASES"
    dup_res = await verify_energy_workflow_histories(
        (
            ReplayGateCase(workflow_id="dup", history_json="{}"),
            ReplayGateCase(workflow_id="dup", history_json="{}"),
        )
    )
    assert dup_res.unwrap_err().code == "DUPLICATE_REPLAY_WORKFLOW_ID"
    assert (
        await verify_history_directory(_GOLDEN_HISTORIES_DIR / "does-not-exist")
    ).unwrap_err().code == "REPLAY_HISTORY_DIR_NOT_FOUND"

    # Non-UTF-8 file fails cleanly via Result (no unhandled UnicodeDecodeError)
    (tmp_path / "subdir.json").mkdir()
    (tmp_path / "corrupt.json").write_bytes(b"\xff\xfe\xfd")
    read_err = await verify_history_directory(tmp_path)
    assert read_err.unwrap_err().code == "REPLAY_HISTORY_READ_FAILED"


@pytest.mark.e2e
def test_golden_temporal_replay_gate_cli_exits_zero() -> None:
    exit_code = replay_gate_cli_main(
        ["--history-dir", str(_GOLDEN_HISTORIES_DIR), "--require-all-workflows"]
    )
    assert exit_code == 0


@pytest.mark.unit
def test_temporal_replay_gate_cli_returns_nonzero_for_missing_dir() -> None:
    bad_exit = replay_gate_cli_main(
        ["--history-dir", str(_GOLDEN_HISTORIES_DIR / "does-not-exist")]
    )
    assert bad_exit == 1
