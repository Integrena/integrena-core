"""4-Stage Surgical Replay enums."""

from __future__ import annotations

from enum import StrEnum


class ReplayStage(StrEnum):
    """Integrena 4-stage surgical replay entrypoints (Source / Bronze / Quarantine / Silver)."""

    STAGE_0_SOURCE_REFETCH = "STAGE_0_SOURCE_REFETCH"
    STAGE_1_BRONZE_RAW = "STAGE_1_BRONZE_RAW"
    STAGE_2_QUARANTINE = "STAGE_2_QUARANTINE"
    STAGE_3_SILVER_EGRESS = "STAGE_3_SILVER_EGRESS"


class ReplayTargetType(StrEnum):
    """Scope of a surgical replay operation."""

    BATCH = "BATCH"
    SLICE = "SLICE"
    METER = "METER"
    RECORD = "RECORD"


class ReplayStatus(StrEnum):
    """Execution status of a replay operation."""

    INITIATED = "INITIATED"
    IN_FLIGHT = "IN_FLIGHT"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
