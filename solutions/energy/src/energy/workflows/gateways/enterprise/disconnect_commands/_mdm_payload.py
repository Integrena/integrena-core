"""MDM callback payload serialization, chunking, and URL origin normalization."""

from __future__ import annotations

import json
from urllib.parse import urlparse

from energy.entities.models import (
    DeviceCommand,
    DeviceCommandBatch,
)
from energy.workflows.gateways.enterprise.disconnect_commands._shared import encode_json_bytes
from seedwork import JsonDict, JsonValue

MDM_CALLBACK_MAX_BYTES = 750_000


def normalized_origin(url: str) -> tuple[str, str, int] | None:
    """Return normalized (scheme, host, port) for an http(s) URL without credentials."""
    stripped = url.strip()
    if not stripped or any(ord(ch) < 32 or ord(ch) == 127 or ch == "\\" for ch in stripped):
        return None
    parsed = urlparse(stripped)
    if parsed.username is not None or parsed.password is not None:
        return None
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if scheme not in ("http", "https") or not host:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    if port is None:
        port = 443 if scheme == "https" else 80
    return (scheme, host, port)


def serialize_command_for_mdm(cmd: DeviceCommand) -> JsonDict:
    """Serialize a canonical DeviceCommand for MDM callback payloads."""
    return {
        "command_id": cmd.id,
        "external_command_id": cmd.external_command_id,
        "meter_serial": cmd.meter_serial,
        "service_point_code": cmd.service_point_code,
        "account_number": cmd.account_number,
        "hes_vendor": cmd.hes_vendor,
        "hes_command_id": cmd.hes_command_id,
        "status": cmd.status.value,
        "outcome_reason_code": (
            cmd.outcome_reason_code.value if cmd.outcome_reason_code is not None else None
        ),
        "outcome_detail": cmd.outcome_detail,
        "dispatched_at_utc": (
            cmd.dispatched_at_utc.isoformat() if cmd.dispatched_at_utc is not None else None
        ),
        "completed_at_utc": (
            cmd.completed_at_utc.isoformat() if cmd.completed_at_utc is not None else None
        ),
    }


def build_mdm_payload_parts(
    *,
    batch: DeviceCommandBatch,
    commands: tuple[DeviceCommand, ...],
    event_kind: str,
    correlation_id: str,
) -> list[tuple[JsonDict, bytes, int]]:
    """Build size-bounded JSON payload parts for MDM callback delivery."""
    serialized_cmds: list[JsonValue] = [serialize_command_for_mdm(c) for c in commands]
    base_envelope: JsonDict = {
        "event_kind": event_kind,
        "batch_id": batch.id,
        "external_batch_id": batch.external_batch_id,
        "source_system": batch.source_system,
        "command_type": batch.command_type.value,
        "response_mode": batch.response_mode.value,
        "status": batch.status.value,
        "total_count": batch.total_count,
        "succeeded_count": batch.succeeded_count,
        "failed_count": batch.failed_count,
        "skipped_count": batch.skipped_count,
        "blocked_count": batch.blocked_count,
        "expired_count": batch.expired_count,
        "cancelled_count": batch.cancelled_count,
        "correlation_id": correlation_id,
    }
    full_dict: JsonDict = {**base_envelope, "commands": serialized_cmds}
    full_bytes = encode_json_bytes(full_dict)
    if len(full_bytes) <= MDM_CALLBACK_MAX_BYTES or len(serialized_cmds) <= 1:
        return [(full_dict, full_bytes, max(1, len(serialized_cmds)))]

    chunks: list[list[JsonValue]] = []
    current: list[JsonValue] = []
    base_overhead = len(encode_json_bytes({**base_envelope, "commands": []})) + 64
    current_size = base_overhead
    for item in serialized_cmds:
        item_size = len(json.dumps(item, separators=(",", ":"), sort_keys=True).encode("utf-8")) + 1
        if current and current_size + item_size > MDM_CALLBACK_MAX_BYTES:
            chunks.append(current)
            current = [item]
            current_size = base_overhead + item_size
        else:
            current.append(item)
            current_size += item_size
    if current:
        chunks.append(current)

    total_parts = len(chunks)
    parts: list[tuple[JsonDict, bytes, int]] = []
    for idx, chunk_cmds in enumerate(chunks, start=1):
        part_dict: JsonDict = {
            **base_envelope,
            "part_index": idx,
            "part_count": total_parts,
            "commands": chunk_cmds,
        }
        parts.append((part_dict, encode_json_bytes(part_dict), len(chunk_cmds)))
    return parts
