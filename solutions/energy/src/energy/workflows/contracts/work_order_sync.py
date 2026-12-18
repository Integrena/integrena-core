"""Flow 3B contracts: WorkOrder -> ERP/FSM outbound synchronization DTOs."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class WorkOrderSyncInput:
    """Input to WorkOrderSyncWorkflow."""

    work_order_id: str
    target_system: str
    idempotency_key: str
    correlation_id: str | None = None
    required_service_point_id: str | None = None
    parent_wait_timeout_seconds: int = 300

    def __post_init__(self) -> None:
        if not self.work_order_id.strip():
            raise ValueError("work_order_id must be non-empty")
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
class SyncWorkOrderActivityRequestDto:
    """Activity input synchronizing one canonical WorkOrder to an ERP/FSM."""

    work_order_id: str
    target_system: str
    idempotency_key: str
    correlation_id: str | None = None
    external_service_point_id: str | None = None
