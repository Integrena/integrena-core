"""SRP unit tests for injection-safe TemporalWorkflowInspector query builder, token codec & error mapping."""

from __future__ import annotations

import pytest
from temporalio.api.enums.v1 import EventType
from temporalio.api.history.v1 import HistoryEvent, WorkflowExecutionTerminatedEventAttributes
from temporalio.service import RPCError, RPCStatusCode

from temporal import (
    TemporalWorkflowInspector,
    WorkflowExecutionStatus,
    build_visibility_query,
    decode_next_page_token,
    encode_next_page_token,
)
from temporal.inspector import _map_temporal_error


@pytest.mark.unit
def test_build_visibility_query_composes_valid_filters() -> None:
    res = build_visibility_query(
        status=WorkflowExecutionStatus.FAILED,
        workflow_type="energy.ReplayWorkflow",
        task_queue="default",
        workflow_id_prefix="replay/batch:01",
    )
    assert res.is_ok
    assert res.unwrap() == (
        "ExecutionStatus = 'Failed' "
        "AND WorkflowType = 'energy.ReplayWorkflow' "
        "AND TaskQueue = 'default' "
        "AND WorkflowId STARTS_WITH 'replay/batch:01'"
    )


@pytest.mark.unit
def test_build_visibility_query_rejects_unknown_status() -> None:
    res = build_visibility_query(status=WorkflowExecutionStatus.UNKNOWN)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_WORKFLOW_STATUS"


@pytest.mark.unit
@pytest.mark.parametrize(
    "malicious_input",
    [
        "energy.ReplayWorkflow' OR '1'='1",
        "bad; DROP TABLE executions",
        "has space",
        "x" * 129,
    ],
)
def test_build_visibility_query_rejects_injection_payloads(malicious_input: str) -> None:
    res = build_visibility_query(workflow_type=malicious_input)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_WORKFLOW_FILTER"


@pytest.mark.unit
def test_page_token_roundtrip_preserves_bytes() -> None:
    raw = b"\x00\x01cursor-token-abc"
    encoded = encode_next_page_token(raw)
    assert encoded is not None
    decoded = decode_next_page_token(encoded)
    assert decoded.is_ok
    assert decoded.unwrap() == raw


@pytest.mark.unit
@pytest.mark.parametrize("bad_cursor", ["!!!invalid$$$", "a", "a" * 5000])
def test_decode_page_token_rejects_invalid_cursors(bad_cursor: str) -> None:
    res = decode_next_page_token(bad_cursor)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_PAGE_TOKEN"


@pytest.mark.unit
def test_extract_timeline_steps_includes_terminated_event_with_scrubbed_reason() -> None:
    inspector = TemporalWorkflowInspector()
    evt = HistoryEvent(
        event_id=9,
        event_type=EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
        workflow_execution_terminated_event_attributes=WorkflowExecutionTerminatedEventAttributes(
            reason="Stopped due to Bearer secret-token-abc"
        ),
    )
    steps = inspector._extract_timeline_steps([evt], fallback_workflow_type="energy.ReplayWorkflow")
    assert len(steps) == 1
    assert steps[0].status == "TERMINATED"
    assert steps[0].error_message is not None
    assert "secret-token-abc" not in steps[0].error_message


@pytest.mark.unit
def test_map_temporal_error_sanitizes_internal_grpc_details() -> None:
    err = _map_temporal_error(
        RPCError("internal-grpc-host:7233 connection reset", RPCStatusCode.UNAVAILABLE, b""),
        operation="cancel_workflow",
        resource_id="wf-1",
        not_found_code="WORKFLOW_NOT_FOUND",
        not_found_message="not found",
        fallback_code="TEMPORAL_CANCEL_FAILED",
        fallback_message="Failed to cancel workflow 'wf-1'.",
    )
    assert err.code == "TEMPORAL_CANCEL_FAILED"
    assert "internal-grpc-host" not in err.message

    conflict = _map_temporal_error(
        RPCError("already completed", RPCStatusCode.FAILED_PRECONDITION, b""),
        operation="cancel_workflow",
        resource_id="wf-1",
        not_found_code="WORKFLOW_NOT_FOUND",
        not_found_message="not found",
        fallback_code="TEMPORAL_CANCEL_FAILED",
        fallback_message="Failed to cancel workflow 'wf-1'.",
    )
    assert conflict.code == "TEMPORAL_STATE_CONFLICT"
