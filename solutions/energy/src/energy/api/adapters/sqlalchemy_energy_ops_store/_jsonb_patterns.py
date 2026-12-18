"""PostgreSQL JSONB containment pattern builders for Energy delivery ledger queries."""

from __future__ import annotations

from seedwork import JsonDict


def meter_event_cluster_patterns(*, event_id: str, external_event_id: str) -> tuple[JsonDict, ...]:
    """Build JSONB containment patterns for METER_EVENT_CLUSTER delivery lookup."""
    patterns: list[JsonDict] = []
    if event_id.strip():
        patterns.append({"outages": [{"outageId": event_id.strip()}]})
    if external_event_id.strip():
        patterns.append({"outages": [{"externalOutageId": external_event_id.strip()}]})
    return tuple(patterns)
