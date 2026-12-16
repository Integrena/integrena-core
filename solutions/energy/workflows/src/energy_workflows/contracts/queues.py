"""Energy Utility Cell EventBus topic constants."""

from __future__ import annotations

from enum import StrEnum


class UtilityTopic(StrEnum):
    """Physically isolated Energy Utility Cell event bus topics."""

    OUTAGES_REALTIME = "energy.outages.realtime"
    AMI_BATCH_READY = "energy.ami.batch_ready"
    COMMANDS_INBOUND = "energy.commands.inbound"
    HES_COMMAND_RESPONSES = "energy.hes.command_responses"
    MASTER_DATA = "energy.master_data"
