"""Flow 3C contracts: MeterAsset -> ERP/CIS outbound synchronization DTOs."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class MeterAssetSyncInput:
    """Input to MeterAssetSyncWorkflow."""

    meter_serial: str
    target_system: str
    idempotency_key: str
    correlation_id: str | None = None
    required_service_point_id: str | None = None
    parent_wait_timeout_seconds: int = 300

    def __post_init__(self) -> None:
        if not self.meter_serial.strip():
            raise ValueError("meter_serial must be non-empty")
        if not self.target_system.strip():
            raise ValueError("target_system must be non-empty")
        if not self.idempotency_key.strip():
            raise ValueError("idempotency_key must be non-empty")
        if (
            isinstance(self.parent_wait_timeout_seconds, bool)
            or self.parent_wait_timeout_seconds < 1
        ):
            raise ValueError("parent_wait_timeout_seconds must be an int >= 1")


@dataclass(frozen=True)
class SyncMeterAssetActivityRequestDto:
    """Activity input synchronizing one canonical MeterAsset to an ERP/CIS."""

    meter_serial: str
    target_system: str
    idempotency_key: str
    correlation_id: str | None = None
    external_service_point_id: str | None = None
