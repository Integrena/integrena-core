"""Pure unit tests for integrena-ami storage value objects."""

from __future__ import annotations

from integrena_ami import BatchIngestContext, SilverCommitReceipt
from integrena_canonical import HesVendor, ProfileType


def test_batch_ingest_context_defaults_to_interval_load() -> None:
    ctx = BatchIngestContext(
        batch_id="ig_bat_001",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_west",
        source_filename="zonos_2026_10_31.json",
        default_meter_serial="MTR-9001",
    )
    assert ctx.default_profile_type is ProfileType.INTERVAL_LOAD
    assert ctx.default_meter_serial == "MTR-9001"


def test_silver_commit_receipt_preserves_counts() -> None:
    receipt = SilverCommitReceipt(
        batch_id="ig_bat_001",
        sink_name="iceberg",
        committed_rows=250_000,
        snapshot_ref="snap_42",
    )
    assert receipt.committed_rows == 250_000
    assert receipt.sink_name == "iceberg"
