"""SRP unit tests for OmsHttpPublisher outage batching, cluster digests, and guards."""

from __future__ import annotations

import httpx
import pytest

from delivery_ledger import TwoPhaseDeliveryExecutor
from energy.entities.models import (
    DeliverySourceRefType,
    HesVendor,
    InboundMeterEvent,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
)
from energy.workflows.gateways.enterprise import OmsHttpPublisher
from http_client import HttpRetryPolicy, ResilientHttpClient

from ._transport_ledger_fakes import InMemoryDeliveryLedgerRepo, StaticResolver, utc


@pytest.mark.unit
async def test_oms_publisher_handles_empty_single_cluster_digest_http_errors() -> None:
    def _oms_handler(request: httpx.Request) -> httpx.Response:
        if "err" in str(request.url):
            return httpx.Response(503, json={"error": "oms unavailable"})
        return httpx.Response(200, json={"ackId": "OMS-ACK-1"})

    repo = InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo)
    o1 = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-o1",
            meter_serial="MTR-1",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            detected_at_utc=utc(4),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-01",
        )
    ).unwrap()
    o2 = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-o2",
            meter_serial="MTR-2",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            detected_at_utc=utc(4),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-01",
        )
    ).unwrap()
    o3 = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-o3",
            meter_serial="MTR-3",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            detected_at_utc=utc(4),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-01",
        )
    ).unwrap()

    async with ResilientHttpClient(
        resolver=StaticResolver(),
        retry_policy=HttpRetryPolicy(max_retries=0),
        transport=httpx.MockTransport(_oms_handler),
    ) as http_client:
        oms = OmsHttpPublisher(
            endpoint_url="https://oms.utility.example/api/outages",
            http_client=http_client,
            delivery_executor=executor,
        )
        # Empty tuple rejected
        assert (
            await oms.publish_outages((), idempotency_key="oms:empty")
        ).unwrap_err().code == "EMPTY_OUTAGE_BATCH"

        # Single event uses DeliverySourceRefType.METER_EVENT
        single_receipt = (await oms.publish_outages((o1,), idempotency_key="oms:single:1")).unwrap()
        assert single_receipt.published_count == 1
        assert (
            len(
                await repo.list_by_source_ref(
                    source_ref_type=DeliverySourceRefType.METER_EVENT, source_ref_id=o1.id
                )
            )
            == 1
        )

        # Distinct fallback clusters of same size on same feeder get distinct member-digest IDs (M14)
        assert (await oms.publish_outages((o1, o2), idempotency_key="oms:c1")).is_ok
        assert (await oms.publish_outages((o1, o3), idempotency_key="oms:c2")).is_ok
        r1 = await repo.get_by_idempotency_key("oms:c1")
        r2 = await repo.get_by_idempotency_key("oms:c2")
        assert r1 is not None and r2 is not None
        assert r1.source_ref_type == DeliverySourceRefType.METER_EVENT_CLUSTER
        assert r1.source_ref_id != r2.source_ref_id

        # HTTP 503 surfaces retryable OMS_HTTP_ERROR
        oms_err = OmsHttpPublisher(
            endpoint_url="https://err.oms.utility.example/api/outages",
            http_client=http_client,
            delivery_executor=executor,
        )
        assert (
            await oms_err.publish_outages((o1,), idempotency_key="oms:err:503")
        ).unwrap_err().code == "OMS_HTTP_ERROR"

        # Non-OUTAGE MeterEvent (single or mixed batch) fails closed with NON_OUTAGE_METER_EVENT
        tamper = MeterEvent.from_inbound(
            InboundMeterEvent(
                external_event_id="ext-tamper-1",
                meter_serial="MTR-9",
                hes_vendor=HesVendor.LANDIS_GYR.value,
                detected_at_utc=utc(4),
                event_category=MeterEventCategory.TAMPER,
                severity=MeterEventSeverity.SINGLE_METER,
            )
        ).unwrap()
        assert (
            await oms.publish_outages((tamper,), idempotency_key="oms:tamper:1")
        ).unwrap_err().code == "NON_OUTAGE_METER_EVENT"
        assert (
            await oms.publish_outages((o1, tamper), idempotency_key="oms:mixed:1")
        ).unwrap_err().code == "NON_OUTAGE_METER_EVENT"

        # Cross-batch redelivery with different correlation_id succeeds idempotently (no payload mismatch)
        first_pub = (
            await oms.publish_outages((o1,), idempotency_key="oms:xbatch:1", correlation_id="b-1")
        ).unwrap()
        second_pub = (
            await oms.publish_outages((o1,), idempotency_key="oms:xbatch:1", correlation_id="b-2")
        ).unwrap()
        assert first_pub.was_idempotent_replay is False
        assert second_pub.was_idempotent_replay is True

        # Long feeder_id fallback cluster source_ref_id stays strictly <= 128 chars
        long_feeder = "FDR-" + ("X" * 124)
        o_long_1 = MeterEvent.from_inbound(
            InboundMeterEvent(
                external_event_id="ext-long-1",
                meter_serial="MTR-L1",
                hes_vendor=HesVendor.LANDIS_GYR.value,
                detected_at_utc=utc(4),
                event_category=MeterEventCategory.OUTAGE,
                severity=MeterEventSeverity.FEEDER,
                feeder_id=long_feeder,
            )
        ).unwrap()
        o_long_2 = MeterEvent.from_inbound(
            InboundMeterEvent(
                external_event_id="ext-long-2",
                meter_serial="MTR-L2",
                hes_vendor=HesVendor.LANDIS_GYR.value,
                detected_at_utc=utc(4),
                event_category=MeterEventCategory.OUTAGE,
                severity=MeterEventSeverity.FEEDER,
                feeder_id=long_feeder,
            )
        ).unwrap()
        (await oms.publish_outages((o_long_1, o_long_2), idempotency_key="oms:long:1")).unwrap()
        long_entry = await repo.get_by_idempotency_key("oms:long:1")
        assert long_entry is not None
        assert len(long_entry.source_ref_id) <= 128

        # Explicit cluster_ref_id > 128 chars is bounded safely
        (
            await oms.publish_outages(
                (o1, o2),
                idempotency_key="oms:longcluster:1",
                cluster_ref_id="C" * 160,
            )
        ).unwrap()
        explicit_long = await repo.get_by_idempotency_key("oms:longcluster:1")
        assert explicit_long is not None
        assert len(explicit_long.source_ref_id) == 128
