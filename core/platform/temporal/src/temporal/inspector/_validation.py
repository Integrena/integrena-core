"""Validation, visibility query construction, pagination, and RPC error mapping."""

from __future__ import annotations

import base64
import binascii
import re
from collections.abc import Sequence

import structlog
from temporalio.service import RPCError, RPCStatusCode

from security import scrub_string_value
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)
from temporal.inspector._models import VISIBILITY_STATUS_MAP, WorkflowExecutionStatus

logger = structlog.get_logger(__name__)

_SAFE_VISIBILITY_IDENT_RE = re.compile(r"^[A-Za-z0-9_.\-:/]{1,128}$")
_SAFE_PAGE_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{1,4096}={0,2}$")
_SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,128}$")
_MAX_PAGE_TOKEN_BYTES = 4096
_MAX_DECODED_PAGE_TOKEN_BYTES = 3072


def validate_visibility_token(field_name: str, value: str) -> Result[str, DomainError]:
    cleaned = value.strip()
    if not _SAFE_VISIBILITY_IDENT_RE.match(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_WORKFLOW_FILTER",
                message=(
                    f"Filter '{field_name}' contains unsupported characters or exceeds 128 chars."
                ),
                remediation_hint="Use only letters, digits, '.', '_', '-', ':', or '/'.",
            )
        )
    return Result.ok(cleaned)


def build_visibility_query(
    *,
    status: WorkflowExecutionStatus | None = None,
    workflow_type: str | None = None,
    workflow_types: Sequence[str] | None = None,
    task_queue: str | None = None,
    workflow_id_prefix: str | None = None,
) -> Result[str, DomainError]:
    """Build a strictly allow-listed Temporal Visibility query string (zero SQL injection)."""
    clauses: list[str] = []
    if status is not None:
        vis_status = VISIBILITY_STATUS_MAP.get(status)
        if vis_status is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORKFLOW_STATUS",
                    message=f"Unsupported workflow status '{status.value}'.",
                )
            )
        clauses.append(f"ExecutionStatus = '{vis_status}'")

    if workflow_type is not None and workflow_type.strip():
        wf_res = validate_visibility_token("workflow_type", workflow_type)
        if wf_res.is_err:
            return Result.fail(wf_res.unwrap_err())
        clauses.append(f"WorkflowType = '{wf_res.unwrap()}'")
    elif workflow_types is not None:
        validated_types: list[str] = []
        seen_types: set[str] = set()
        for raw_wf_type in workflow_types:
            if not raw_wf_type.strip():
                continue
            wf_res = validate_visibility_token("workflow_types", raw_wf_type)
            if wf_res.is_err:
                return Result.fail(wf_res.unwrap_err())
            token = wf_res.unwrap()
            if token not in seen_types:
                seen_types.add(token)
                validated_types.append(token)
        if not validated_types or len(validated_types) > 50:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORKFLOW_FILTER",
                    message="workflow_types must contain between 1 and 50 non-blank workflow type names.",
                    remediation_hint="Supply one or more valid Temporal workflow type identifiers.",
                )
            )
        if len(validated_types) == 1:
            clauses.append(f"WorkflowType = '{validated_types[0]}'")
        else:
            joined = ", ".join(f"'{t}'" for t in validated_types)
            clauses.append(f"WorkflowType IN ({joined})")

    if task_queue is not None and task_queue.strip():
        tq_res = validate_visibility_token("task_queue", task_queue)
        if tq_res.is_err:
            return Result.fail(tq_res.unwrap_err())
        clauses.append(f"TaskQueue = '{tq_res.unwrap()}'")

    if workflow_id_prefix is not None and workflow_id_prefix.strip():
        id_res = validate_visibility_token("workflow_id_prefix", workflow_id_prefix)
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        clauses.append(f"WorkflowId STARTS_WITH '{id_res.unwrap()}'")

    return Result.ok(" AND ".join(clauses))


def decode_next_page_token(raw_token: str | None) -> Result[bytes | None, DomainError]:
    """Decode and strictly validate an opaque base64url pagination cursor."""
    if raw_token is None or not raw_token.strip():
        return Result.ok(None)
    cleaned = raw_token.strip()
    if len(cleaned) > _MAX_PAGE_TOKEN_BYTES or not _SAFE_PAGE_TOKEN_RE.match(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_PAGE_TOKEN",
                message="Pagination cursor is not valid base64url.",
            )
        )
    unpadded = cleaned.rstrip("=")
    if len(unpadded) % 4 == 1:
        return Result.fail(
            ValidationError(
                code="INVALID_PAGE_TOKEN",
                message="Pagination cursor has invalid base64url length.",
            )
        )
    padding = "=" * ((4 - len(unpadded) % 4) % 4)
    try:
        decoded = base64.urlsafe_b64decode(unpadded + padding)
    except (binascii.Error, ValueError):
        return Result.fail(
            ValidationError(
                code="INVALID_PAGE_TOKEN",
                message="Pagination cursor is not valid base64url.",
            )
        )
    if len(decoded) > _MAX_DECODED_PAGE_TOKEN_BYTES:
        return Result.fail(
            ValidationError(
                code="INVALID_PAGE_TOKEN",
                message="Decoded pagination cursor exceeds maximum allowed size.",
            )
        )
    return Result.ok(decoded if decoded else None)


def encode_next_page_token(raw_bytes: bytes | None) -> str | None:
    if not raw_bytes:
        return None
    return base64.urlsafe_b64encode(raw_bytes).decode("ascii").rstrip("=")


def validate_non_empty_id(field_name: str, value: str, *, code: str) -> Result[str, DomainError]:
    cleaned = value.strip()
    if not cleaned or len(cleaned) > 512:
        return Result.fail(
            ValidationError(
                code=code,
                message=f"{field_name} must be non-empty and at most 512 characters.",
            )
        )
    return Result.ok(cleaned)


def normalize_optional_run_id(run_id: str | None) -> Result[str | None, DomainError]:
    if run_id is None:
        return Result.ok(None)
    cleaned = run_id.strip()
    if not cleaned or not _SAFE_RUN_ID_RE.match(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_RUN_ID",
                message="run_id must be a valid non-empty identifier.",
            )
        )
    return Result.ok(cleaned)


def _map_temporal_error(
    exc: BaseException,
    *,
    operation: str,
    resource_id: str,
    not_found_code: str,
    not_found_message: str,
    fallback_code: str,
    fallback_message: str,
) -> DomainError:
    """Map Temporal RPC and transport failures to structured DomainErrors without leaking gRPC internals."""
    if isinstance(exc, RPCError):
        if exc.status is RPCStatusCode.NOT_FOUND:
            return NotFoundError(code=not_found_code, message=not_found_message)
        if exc.status is RPCStatusCode.INVALID_ARGUMENT:
            return ValidationError(
                code="TEMPORAL_INVALID_ARGUMENT",
                message=f"Temporal rejected arguments for {operation} on '{resource_id}'.",
            )
        if exc.status in (RPCStatusCode.FAILED_PRECONDITION, RPCStatusCode.ALREADY_EXISTS):
            return ConflictError(
                code="TEMPORAL_STATE_CONFLICT",
                message=(
                    f"Cannot execute {operation} on '{resource_id}' in its current Temporal state."
                ),
            )
    logger.exception(
        "temporal_inspector_operation_failed",
        operation=operation,
        resource_id=resource_id,
        error=scrub_string_value(str(exc)),
    )
    return TransientError(
        code=fallback_code,
        message=fallback_message,
        remediation_hint="Verify Temporal Server connectivity and retry.",
    )
