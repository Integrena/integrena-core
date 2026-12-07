"""Pure domain repository Protocols for Integrena operational entities."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Protocol

from integrena_canonical.models.batch_manifest import BatchManifest
from integrena_canonical.models.meter_asset import MeterAsset
from integrena_canonical.result import DomainError, Result


class MeterAssetRepositoryPort(Protocol):
    """Port for SCD Type-2 Meter-to-HES Asset Directory persistence."""

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None: ...

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None: ...

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]: ...

    async def list_current_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterAsset]: ...


class BatchManifestRepositoryPort(Protocol):
    """Port for zero-loss AMI BatchManifest persistence."""

    async def get_by_id(self, batch_id: str) -> BatchManifest | None: ...

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None: ...

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]: ...
