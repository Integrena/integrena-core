"""Hexagonal storage and ingest context ports for integrena-ami (zero cloud SDK lock-in)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from integrena_canonical import HesVendor, ProfileType


@dataclass(frozen=True)
class BatchIngestContext:
    """Envelope metadata carried alongside raw bytes for vendor parsers."""

    batch_id: str
    hes_vendor: HesVendor | str
    hes_endpoint_key: str
    source_filename: str
    default_meter_serial: str | None = None
    default_profile_type: ProfileType = ProfileType.INTERVAL_LOAD
    correlation_id: str | None = None


@dataclass(frozen=True)
class SilverCommitReceipt:
    """Immutable receipt returned by Iceberg, ClickHouse, or Composite Silver sinks."""

    batch_id: str
    sink_name: str
    committed_rows: int
    snapshot_ref: str


class ObjectStoragePort(Protocol):
    """Cloud-agnostic object store port (S3 / MinIO / ADLS / GCS) with Byte-Range support."""

    def get_bytes(self, uri: str) -> bytes: ...

    def get_byte_range(self, uri: str, *, offset: int, length: int) -> bytes: ...

    def put_bytes(
        self, uri: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> str: ...
