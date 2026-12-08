"""Energy Utility Cell EventBus topics and bulkhead Temporal Task Queue constants."""

from __future__ import annotations

import re
from enum import StrEnum

from canonical import HesVendor

_VENDOR_QUEUE_KEY_RE = re.compile(r"^[a-z0-9_-]{1,64}$")


class UtilityTopic(StrEnum):
    """Physically isolated Energy Utility Cell event bus topics."""

    OUTAGES_REALTIME = "energy.outages.realtime"
    AMI_BATCH_READY = "energy.ami.batch_ready"
    COMMANDS_INBOUND = "energy.commands.inbound"
    MASTER_DATA = "energy.master_data"


class UtilityTaskQueue(StrEnum):
    """Physically isolated Temporal Task Queues enforcing storm/bulk/HES bulkheads."""

    STORM_ESCALATIONS = "storm-escalations"
    AMI_BULK = "ami-bulk"
    COMMANDS_ERP = "commands-erp"
    HES_LANDIS_GYR = "hes-landis_gyr"
    HES_ITRON = "hes-itron"
    HES_SIEMENS = "hes-siemens"
    HES_ZONOS = "hes-zonos"
    HES_SENSUS = "hes-sensus"


_HES_QUEUE_MAP: dict[str, str] = {
    HesVendor.LANDIS_GYR.value: UtilityTaskQueue.HES_LANDIS_GYR.value,
    HesVendor.ITRON.value: UtilityTaskQueue.HES_ITRON.value,
    HesVendor.SIEMENS.value: UtilityTaskQueue.HES_SIEMENS.value,
    HesVendor.ZONOS.value: UtilityTaskQueue.HES_ZONOS.value,
    HesVendor.SENSUS.value: UtilityTaskQueue.HES_SENSUS.value,
}


def hes_task_queue_for(hes_vendor: str) -> str:
    """Resolve the dedicated per-HES rate-limited Temporal Task Queue name."""
    normalized = hes_vendor.strip().lower()
    if normalized in _HES_QUEUE_MAP:
        return _HES_QUEUE_MAP[normalized]
    if not normalized or not _VENDOR_QUEUE_KEY_RE.fullmatch(normalized):
        raise ValueError("hes_vendor must match ^[a-z0-9_-]{1,64}$")
    return f"hes-{normalized}"
