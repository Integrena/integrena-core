"""Streaming high-volume 'Last Gasp' outage event generator with real-time emission timestamps."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, datetime

from energy.entities.models import (
    HesVendor,
    MeterAsset,
    MeterEventSeverity,
)
from pubsub import PubSubEnvelope
from simulators.hes.base import IEC_61968_9_POWER_DOWN_EVENT_CODE


def iter_outage_burst_envelopes(
    *,
    event_count: int,
    feeder_count: int,
    assets: tuple[MeterAsset, ...],
    duplicate_count: int = 0,
    poison_pill_count: int = 0,
    burst_id: str = "BURST-2026-ALPHA",
    stamp_per_event_utc: bool = True,
) -> Iterator[PubSubEnvelope]:
    """Stream deterministic Last-Gasp envelopes, stamping fresh ``detected_at_utc`` at emission."""
    if isinstance(event_count, bool) or event_count < 1:
        raise ValueError(f"event_count must be >= 1, got {event_count!r}")
    if isinstance(feeder_count, bool) or feeder_count < 1:
        raise ValueError(f"feeder_count must be >= 1, got {feeder_count!r}")
    if isinstance(duplicate_count, bool) or duplicate_count < 0:
        raise ValueError(f"duplicate_count must be >= 0, got {duplicate_count!r}")
    if isinstance(poison_pill_count, bool) or poison_pill_count < 0:
        raise ValueError(f"poison_pill_count must be >= 0, got {poison_pill_count!r}")

    asset_count = len(assets)
    fixed_now = datetime.now(UTC)

    def _now() -> datetime:
        return datetime.now(UTC) if stamp_per_event_utc else fixed_now

    for idx in range(event_count):
        now_utc = _now()
        feeder_idx = idx % feeder_count
        xfmr_idx = (idx // feeder_count) % 5
        if asset_count > 0:
            asset = assets[idx % asset_count]
            meter_serial = asset.meter_serial
            sp_id = asset.service_point_code or f"SP-BURST-{idx + 1:07d}"
            hes_vendor = HesVendor.LANDIS_GYR.value
        else:
            meter_serial = f"MTR-BURST-{idx + 1:07d}"
            sp_id = f"SP-BURST-{idx + 1:07d}"
            hes_vendor = HesVendor.LANDIS_GYR.value

        severity = (
            MeterEventSeverity.FEEDER.value
            if idx % 20 == 0
            else MeterEventSeverity.TRANSFORMER.value
            if idx % 5 == 0
            else MeterEventSeverity.SINGLE_METER.value
        )
        payload = {
            "external_outage_id": f"{burst_id}-LG-{idx + 1:07d}",
            "meter_serial": meter_serial,
            "hes_vendor": hes_vendor,
            "event_type_code": IEC_61968_9_POWER_DOWN_EVENT_CODE,
            "detected_at_utc": now_utc.isoformat(),
            "severity": severity,
            "service_point_id": sp_id,
            "transformer_id": f"XFMR-{feeder_idx + 1:03d}-{xfmr_idx + 1:03d}",
            "feeder_id": f"FDR-{feeder_idx + 1:03d}",
        }
        yield PubSubEnvelope(
            event_id=f"{burst_id}-ev-{idx + 1:07d}",
            event_type="energy.outage.last_gasp",
            payload_bytes=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            partition_key=meter_serial,
            correlation_id=burst_id,
            produced_at_utc=now_utc,
        )

    for dup_idx in range(min(duplicate_count, event_count)):
        now_utc = _now()
        feeder_idx = dup_idx % feeder_count
        if asset_count > 0:
            dup_asset = assets[dup_idx % asset_count]
            meter_serial = dup_asset.meter_serial
            dup_vendor = HesVendor.LANDIS_GYR.value
        else:
            meter_serial = f"MTR-BURST-{dup_idx + 1:07d}"
            dup_vendor = HesVendor.LANDIS_GYR.value
        payload = {
            "external_outage_id": f"{burst_id}-LG-{dup_idx + 1:07d}",
            "meter_serial": meter_serial,
            "hes_vendor": dup_vendor,
            "event_type_code": IEC_61968_9_POWER_DOWN_EVENT_CODE,
            "detected_at_utc": now_utc.isoformat(),
            "severity": MeterEventSeverity.FEEDER.value,
            "feeder_id": f"FDR-{feeder_idx + 1:03d}",
        }
        yield PubSubEnvelope(
            event_id=f"{burst_id}-dup-{dup_idx + 1:07d}",
            event_type="energy.outage.last_gasp",
            payload_bytes=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            partition_key=meter_serial,
            correlation_id=burst_id,
            produced_at_utc=now_utc,
        )

    for p_idx in range(poison_pill_count):
        now_utc = _now()
        yield PubSubEnvelope(
            event_id=f"{burst_id}-poison-{p_idx + 1:06d}",
            event_type="energy.outage.last_gasp",
            payload_bytes=f"{{corrupt-outage-payload-{p_idx}".encode(),
            partition_key=f"POISON-{p_idx}",
            correlation_id=burst_id,
            produced_at_utc=now_utc,
        )


def iter_outage_burst_batches(
    *,
    event_count: int,
    feeder_count: int,
    assets: tuple[MeterAsset, ...],
    batch_size: int,
    duplicate_count: int = 0,
    poison_pill_count: int = 0,
    burst_id: str = "BURST-2026-ALPHA",
) -> Iterator[list[PubSubEnvelope]]:
    """Yield bounded chunks of Last-Gasp envelopes for concurrent O(1)-memory streaming publish."""
    if isinstance(batch_size, bool) or batch_size < 1:
        raise ValueError(f"batch_size must be >= 1, got {batch_size!r}")
    chunk: list[PubSubEnvelope] = []
    for envelope in iter_outage_burst_envelopes(
        event_count=event_count,
        feeder_count=feeder_count,
        assets=assets,
        duplicate_count=duplicate_count,
        poison_pill_count=poison_pill_count,
        burst_id=burst_id,
        stamp_per_event_utc=True,
    ):
        chunk.append(envelope)
        if len(chunk) >= batch_size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk
