"""Canonical entity ID prefixes for domain models."""

from __future__ import annotations

from enum import StrEnum


class IdPrefix(StrEnum):
    """Canonical entity ID prefixes across Integrena domain models."""

    METER_ASSET = "ig_mtr"
    BATCH_MANIFEST = "ig_bat"
    EXTRACTION_JOB = "ig_job"
    EXTRACTION_SLICE = "ig_slc"
    DELIVERY_LEDGER = "ig_dlv"
    OUTAGE = "ig_out"
    AUDIT_LOG = "ig_aud"
    RAW_EVENT_AUDIT = "ig_raw"
    GLOBAL_ENTITY_MAP = "ig_gem"
    SERVICE_ORDER = "ig_sro"
    WORK_ORDER = "ig_wko"
    DEVICE_COMMAND = "ig_cmd"
    CONNECTION = "ig_con"
    CONNECTION_ENTITY = "ig_ent"
    SYNC_RUN = "ig_run"
    CONSUMER = "ig_csm"
    PREMISE = "ig_prm"
    SERVICE_POINT = "ig_svp"
    METER_HES_BINDING = "ig_mhb"
    GRID_TOPOLOGY = "ig_gtp"
    REPLAY = "ig_rpl"
    POLICY = "ig_pol"
    CALENDAR_EVENT = "ig_cal"
    DEVICE_COMMAND_BATCH = "ig_cmb"
    WEBHOOK_ENDPOINT = "ig_whk"
    WEBHOOK_EVENT_ROUTE = "ig_whr"
