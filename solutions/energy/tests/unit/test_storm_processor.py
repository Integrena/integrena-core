"""Unit tests for the hurricane-safe StormOutageMicroBatchProcessor."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from canonical import (
    HesVendor,
    OutageEvent,
    OutageRecord,
    OutageSeverity,
    OutageStatus,
)
from energy.contracts import UtilityTopic
from energy.storm_worker import StormOutageMicroBatchProcessor, parse_outage_event_bytes
from pubsub import (
    InMemoryBatchConsumer,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    PubSubEnvelope,
)

from .._fakes import FakeOmsPublisher, InMemoryMeterAssetRepo, InMemoryOutageRepo, make_meter_asset


@pytest.mark.unit
def test_parse_outage_event_bytes_rejects_naive_timestamps() -> None:
    bad = json.dumps(
        {
            "external_outage_id": "out-1",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_outage_event_bytes(bad)


@pytest.mark.unit
def test_parse_outage_event_bytes_rejects_oversized_meter_serial() -> None:
    bad = json.dumps(
        {
            "external_outage_id": "out-1",
            "meter_serial": "M" * 200,
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    with pytest.raises(ValueError, match="meter_serial"):
        parse_outage_event_bytes(bad)


@pytest.mark.unit
def test_parse_outage_event_bytes_rejects_nul_byte_poison_pill() -> None:
    bad = json.dumps(
        {
            "external_outage_id": "out-\x00poison",
            "meter_serial": "M1",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    with pytest.raises(ValueError, match="control/NUL"):
        parse_outage_event_bytes(bad)


@pytest.mark.unit
async def test_storm_processor_chunks_unmapped_singles_into_batched_oms_calls() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    outage_repo = InMemoryOutageRepo()
    oms = FakeOmsPublisher()
    processor = StormOutageMicroBatchProcessor(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        outage_repo=outage_repo,
        oms_publisher=oms,
    )
    envelopes = [
        PubSubEnvelope.create(
            event_type="outage.last_gasp",
            payload_bytes=json.dumps(
                {
                    "external_outage_id": f"out-u-{i}",
                    "meter_serial": f"M-U-{i}",
                    "hes_vendor": "itron",
                    "detected_at_utc": "2026-06-01T10:00:00+00:00",
                    "severity": "SINGLE_METER",
                }
            ).encode("utf-8"),
        ).unwrap()
        for i in range(150)
    ]
    await pub.publish_batch(f"memory://{UtilityTopic.OUTAGES_REALTIME.value}", envelopes)
    consumer = InMemoryBatchConsumer(
        bus,
        source_uri=f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        group_id="storm-workers",
        handler=processor.handle_batch,
        dlq_publisher=pub,
    )
    await consumer.start()
    assert (await consumer.consume_once()).unwrap() == 150
    # 150 unmapped single-meter outages batched into 2 OMS calls (100 + 50), not 150 serial calls!
    assert len(oms.published) == 2
    assert sum(len(batch) for _, _, batch in oms.published) == 150


@pytest.mark.unit
async def test_storm_processor_batches_topology_lookup_routes_corrupt_to_dlq() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    asset_repo = InMemoryMeterAssetRepo(
        [
            make_meter_asset("M-100", HesVendor.LANDIS_GYR, "lg-1", feeder_id="FDR-ALPHA"),
            make_meter_asset("M-101", HesVendor.LANDIS_GYR, "lg-1", feeder_id="FDR-ALPHA"),
        ]
    )
    outage_repo = InMemoryOutageRepo()
    oms = FakeOmsPublisher()
    processor = StormOutageMicroBatchProcessor(
        meter_asset_repo=asset_repo,
        outage_repo=outage_repo,
        oms_publisher=oms,
    )

    valid_1 = json.dumps(
        {
            "external_outage_id": "out-100",
            "meter_serial": "M-100",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "FEEDER",
        }
    ).encode("utf-8")
    valid_2 = json.dumps(
        {
            "external_outage_id": "out-101",
            "meter_serial": "M-101",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:01+00:00",
            "severity": "FEEDER",
        }
    ).encode("utf-8")
    await pub.publish_batch(
        f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        [
            PubSubEnvelope.create(
                event_type="outage.last_gasp", payload_bytes=valid_1, partition_key="M-100"
            ).unwrap(),
            PubSubEnvelope.create(
                event_type="outage.last_gasp", payload_bytes=valid_2, partition_key="M-101"
            ).unwrap(),
            PubSubEnvelope.create(
                event_type="outage.last_gasp", payload_bytes=b"{not-json", partition_key="M-BAD"
            ).unwrap(),
        ],
    )

    consumer = InMemoryBatchConsumer(
        bus,
        source_uri=f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        group_id="storm-workers",
        handler=processor.handle_batch,
        dlq_publisher=pub,
    )
    await consumer.start()
    res = await consumer.consume_once()
    assert res.is_ok
    assert res.unwrap() == 3
    assert asset_repo.batch_lookup_calls == 1
    assert processor.last_batch_stats.upserted_count == 2
    assert processor.last_batch_stats.rejected_count == 1
    assert processor.cumulative_stats.published_count == 2
    assert outage_repo.records["out-100"].feeder_id == "FDR-ALPHA"
    assert oms.published[0][1] == "FDR-ALPHA"
    assert len(bus.topic_messages(f"{UtilityTopic.OUTAGES_REALTIME.value}.dlq")) == 1


@pytest.mark.unit
async def test_storm_processor_deduplicates_batch_skips_restored_from_oms() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    outage_repo = InMemoryOutageRepo()
    t0 = datetime(2026, 6, 1, 9, 0, tzinfo=UTC)
    restored = OutageRecord.open_from_event(
        OutageEvent("out-already-restored", "M-R", "landis_gyr", t0, OutageSeverity.SINGLE_METER)
    )
    await outage_repo.bulk_upsert([restored])
    await outage_repo.mark_restored(
        external_outage_id="out-already-restored",
        restored_at_utc=datetime(2026, 6, 1, 9, 30, tzinfo=UTC),
    )

    oms = FakeOmsPublisher()
    processor = StormOutageMicroBatchProcessor(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        outage_repo=outage_repo,
        oms_publisher=oms,
    )
    dup_a = json.dumps(
        {
            "external_outage_id": "out-dup",
            "meter_serial": "M-D",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    dup_b = json.dumps(
        {
            "external_outage_id": "out-dup",
            "meter_serial": "M-D",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:01+00:00",
            "severity": "FEEDER",
        }
    ).encode("utf-8")
    stale_restored = json.dumps(
        {
            "external_outage_id": "out-already-restored",
            "meter_serial": "M-R",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T09:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    await pub.publish_batch(
        f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        [
            PubSubEnvelope.create(event_type="outage.last_gasp", payload_bytes=dup_a).unwrap(),
            PubSubEnvelope.create(event_type="outage.last_gasp", payload_bytes=dup_b).unwrap(),
            PubSubEnvelope.create(
                event_type="outage.last_gasp", payload_bytes=stale_restored
            ).unwrap(),
        ],
    )
    consumer = InMemoryBatchConsumer(
        bus,
        source_uri=f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        group_id="storm-workers",
        handler=processor.handle_batch,
        dlq_publisher=pub,
    )
    await consumer.start()
    assert (await consumer.consume_once()).unwrap() == 3
    assert len(oms.published) == 1
    assert len(oms.published[0][2]) == 1
    assert oms.published[0][2][0].external_outage_id == "out-dup"
    assert oms.published[0][2][0].severity is OutageSeverity.FEEDER
    assert outage_repo.records["out-already-restored"].status is OutageStatus.RESTORED


@pytest.mark.unit
async def test_storm_processor_nacks_on_database_failure_recovers_on_retry() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    outage_repo = InMemoryOutageRepo(fail_upsert=True)
    oms = FakeOmsPublisher()
    processor = StormOutageMicroBatchProcessor(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        outage_repo=outage_repo,
        oms_publisher=oms,
    )

    payload = json.dumps(
        {
            "external_outage_id": "out-retry",
            "meter_serial": "M-200",
            "hes_vendor": "itron",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    await pub.publish(
        f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        PubSubEnvelope.create(event_type="outage.last_gasp", payload_bytes=payload).unwrap(),
    )

    consumer = InMemoryBatchConsumer(
        bus,
        source_uri=f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        group_id="storm-workers",
        handler=processor.handle_batch,
        dlq_publisher=pub,
    )
    await consumer.start()
    assert (await consumer.consume_once()).unwrap() == 0

    outage_repo.fail_upsert = False
    assert (await consumer.consume_once()).unwrap() == 1
    assert "out-retry" in outage_repo.records


@pytest.mark.unit
async def test_storm_processor_nacks_on_oms_publish_failure() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    outage_repo = InMemoryOutageRepo()
    oms = FakeOmsPublisher(fail_publish=True)
    processor = StormOutageMicroBatchProcessor(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        outage_repo=outage_repo,
        oms_publisher=oms,
    )
    payload = json.dumps(
        {
            "external_outage_id": "out-oms-fail",
            "meter_serial": "M-300",
            "hes_vendor": "itron",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "SINGLE_METER",
        }
    ).encode("utf-8")
    await pub.publish(
        f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        PubSubEnvelope.create(event_type="outage.last_gasp", payload_bytes=payload).unwrap(),
    )
    consumer = InMemoryBatchConsumer(
        bus,
        source_uri=f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        group_id="storm-workers",
        handler=processor.handle_batch,
        dlq_publisher=pub,
    )
    await consumer.start()
    assert (await consumer.consume_once()).unwrap() == 0
