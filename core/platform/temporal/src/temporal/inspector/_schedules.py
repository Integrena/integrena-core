"""Internal Temporal Schedule listing and lifecycle mutation helpers for TemporalWorkflowInspector."""

from __future__ import annotations

from datetime import timedelta

from temporalio.client import Client
from temporalio.service import RPCError

from seedwork import DomainError, Result
from temporal.inspector._models import WorkflowSchedulePage
from temporal.inspector._timeline import map_schedule_entry
from temporal.inspector._validation import (
    _map_temporal_error,
    decode_next_page_token,
    encode_next_page_token,
    validate_non_empty_id,
)


async def list_schedules_page(
    client: Client,
    *,
    query: str | None = None,
    page_size: int,
    max_page_size: int,
    next_page_token: str | None = None,
    rpc_timeout: timedelta,
) -> Result[WorkflowSchedulePage, DomainError]:
    token_res = decode_next_page_token(next_page_token)
    if token_res.is_err:
        return Result.fail(token_res.unwrap_err())
    clamped_size = max(1, min(page_size, max_page_size))
    cleaned_query = query.strip() if isinstance(query, str) and query.strip() else None
    try:
        iterator = await client.list_schedules(
            query=cleaned_query,
            page_size=clamped_size,
            next_page_token=token_res.unwrap(),
            rpc_timeout=rpc_timeout,
        )
        await iterator.fetch_next_page(page_size=clamped_size)
    except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
        return Result.fail(
            _map_temporal_error(
                exc,
                operation="list_schedules",
                resource_id="schedules",
                not_found_code="SCHEDULE_NOT_FOUND",
                not_found_message="Temporal schedule namespace was not found.",
                fallback_code="TEMPORAL_UNAVAILABLE",
                fallback_message="Unable to list schedules from Temporal Server.",
            )
        )

    items = [map_schedule_entry(entry) for entry in iterator.current_page or ()]
    return Result.ok(
        WorkflowSchedulePage(
            items=tuple(items),
            next_page_token=encode_next_page_token(iterator.next_page_token),
        )
    )


async def mutate_schedule_action(
    client: Client,
    *,
    schedule_id: str,
    action: str,
    note: str = "",
    rpc_timeout: timedelta,
) -> Result[None, DomainError]:
    id_res = validate_non_empty_id("schedule_id", schedule_id, code="INVALID_SCHEDULE_ID")
    if id_res.is_err:
        return Result.fail(id_res.unwrap_err())
    cleaned_id = id_res.unwrap()
    handle = client.get_schedule_handle(cleaned_id)
    try:
        if action == "pause":
            await handle.pause(note=note.strip(), rpc_timeout=rpc_timeout)
        elif action == "unpause":
            await handle.unpause(note=note.strip(), rpc_timeout=rpc_timeout)
        else:
            await handle.trigger(rpc_timeout=rpc_timeout)
    except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
        op_map = {
            "pause": (
                "pause_schedule",
                "TEMPORAL_SCHEDULE_PAUSE_FAILED",
                f"Failed to pause schedule '{cleaned_id}'.",
            ),
            "unpause": (
                "unpause_schedule",
                "TEMPORAL_SCHEDULE_UNPAUSE_FAILED",
                f"Failed to resume schedule '{cleaned_id}'.",
            ),
            "trigger": (
                "trigger_schedule",
                "TEMPORAL_SCHEDULE_TRIGGER_FAILED",
                f"Failed to trigger schedule '{cleaned_id}'.",
            ),
        }
        op, fallback_code, fallback_msg = op_map[action]
        return Result.fail(
            _map_temporal_error(
                exc,
                operation=op,
                resource_id=cleaned_id,
                not_found_code="SCHEDULE_NOT_FOUND",
                not_found_message=f"Temporal schedule '{cleaned_id}' was not found.",
                fallback_code=fallback_code,
                fallback_message=fallback_msg,
            )
        )
    return Result.ok(None)
