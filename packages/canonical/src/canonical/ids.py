"""Cryptographically secure prefix-based domain identifier generation."""

from __future__ import annotations

import secrets
from enum import StrEnum


class IdPrefix(StrEnum):
    """Canonical entity ID prefixes across Integrena."""

    METER_ASSET = "ig_mtr"
    BATCH_MANIFEST = "ig_bat"
    EXTRACTION_JOB = "ig_job"
    EXTRACTION_SLICE = "ig_slc"
    DELIVERY_LEDGER = "ig_dlv"
    OUTAGE = "ig_out"
    AUDIT_LOG = "ig_aud"
    DOMAIN_EVENT = "ig_evt"
    TRACE = "ig_trc"
    TRACE_EVENT = "ig_tev"
    REPLAY = "ig_rpl"
    RAW_EVENT_AUDIT = "ig_raw"
    GLOBAL_ENTITY_MAP = "ig_gem"
    SERVICE_ORDER = "ig_sro"
    WORK_ORDER = "ig_wko"
    DEVICE_COMMAND = "ig_cmd"
    CONNECTION = "ig_con"
    CONNECTION_ENTITY = "ig_ent"
    SYNC_RUN = "ig_run"


def generate_id(prefix: IdPrefix | str, *, byte_length: int = 12) -> str:
    """Generates a prefixed cryptographically random URL-safe identifier."""
    raw_prefix = prefix.value if isinstance(prefix, IdPrefix) else prefix.strip()
    if not raw_prefix:
        raise ValueError("ID prefix must be non-empty.")
    return f"{raw_prefix}_{secrets.token_hex(byte_length)}"
