"""Pure frozen dataclass domain events for Integrena energy models."""

from __future__ import annotations

from dataclasses import dataclass

from seedwork import DomainEvent


@dataclass(frozen=True)
class MeterAssetRegistered(DomainEvent):
    """Emitted when a new authoritative MeterAsset version becomes active."""

    meter_serial: str = ""
    hes_vendor: str = ""


@dataclass(frozen=True)
class BatchManifestNormalized(DomainEvent):
    """Emitted when a Bronze AMI batch reaches balanced Silver + Quarantine state."""

    valid_row_count: int = 0
    quarantined_row_count: int = 0
    duplicate_row_count: int = 0
