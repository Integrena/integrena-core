"""Canonical entity ID prefixes for Energy vertical domain models."""

from __future__ import annotations

from enum import StrEnum


class EnergyIdPrefix(StrEnum):
    """Canonical entity ID prefixes for Energy & Utilities domain models."""

    METER_ASSET = "ig_mtr"
    BATCH_MANIFEST = "ig_bat"
    EXTRACTION_JOB = "ig_job"
    EXTRACTION_SLICE = "ig_slc"
    METER_EVENT = "ig_mev"
    SERVICE_ORDER = "ig_sro"
    WORK_ORDER = "ig_wko"
    DEVICE_COMMAND = "ig_cmd"
    CONSUMER = "ig_csm"
    PREMISE = "ig_prm"
    SERVICE_POINT = "ig_svp"
    METER_HES_BINDING = "ig_mhb"
    GRID_TOPOLOGY = "ig_gtp"
    POLICY = "ig_pol"
    CALENDAR_EVENT = "ig_cal"
    DEVICE_COMMAND_BATCH = "ig_cmb"
