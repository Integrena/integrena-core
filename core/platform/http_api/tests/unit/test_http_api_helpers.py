"""Unit tests for Layer-1 http_api workflow_correlation, audit_helpers, and get_runtime_settings."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi import FastAPI, HTTPException, Request

from audit import OperatorAuditEntry, PlatformAuditAction
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from config import RuntimeSettings
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from http_api import (
    AuthenticatedOperator,
    OpsPage,
    PlatformOpsStorePort,
    WorkflowPipelineContext,
    append_operator_audit,
    extract_workflow_correlation_id,
    get_runtime_settings,
    require_aware_now,
    validate_audit_resource_id,
    validate_operator_reason,
    validate_optional_run_id,
)
from seedwork import DomainError, Result, TransientError


class _StubPlatformOpsStore(PlatformOpsStorePort):
    def __init__(self, *, fail_audit: bool = False) -> None:
        self.fail_audit = fail_audit
        self.audit_entries: list[OperatorAuditEntry] = []

    async def ping(self) -> bool:
        return True

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeliveryLedgerEntry]:
        _ = (
            target_system,
            status,
            correlation_id,
            external_ack_id,
            from_utc,
            to_utc,
            limit,
            offset,
        )
        return OpsPage(items=(), total_count=0)

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        _ = delivery_id
        return None

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        if self.fail_audit:
            return Result.fail(TransientError(code="DB_DOWN", message="audit table down"))
        self.audit_entries.append(entry)
        return Result.ok(entry)

    async def list_audit_log(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[OperatorAuditEntry]:
        _ = (actor_subject, action, resource_type, resource_id, from_utc, to_utc, limit, offset)
        return OpsPage(items=tuple(self.audit_entries), total_count=len(self.audit_entries))

    async def get_platform_workflow_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        _ = (workflow_id, workflow_type)
        return WorkflowPipelineContext()


def _make_operator() -> AuthenticatedOperator:
    return AuthenticatedOperator(
        subject="usr_operator",
        org_unit_id="opco_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("role_operator",),
        ),
        email="op@utility.example",
        mfa_verified=True,
    )


@pytest.mark.unit
def test_extract_workflow_correlation_id_parses_stream_prefix() -> None:
    assert extract_workflow_correlation_id("stream-outage_telemetry-batch-42") == "batch-42"


@pytest.mark.unit
def test_extract_workflow_correlation_id_parses_sync_prefix() -> None:
    assert extract_workflow_correlation_id("sync:ig_con_1:ig_cen_1:corr-99") == "corr-99"


@pytest.mark.unit
def test_extract_workflow_correlation_id_falls_back_to_trimmed_id() -> None:
    assert extract_workflow_correlation_id("  cmd:hook:abc  ") == "cmd:hook:abc"


@pytest.mark.unit
def test_validate_operator_reason_enforces_bounds() -> None:
    assert validate_operator_reason("   ").is_err
    assert validate_operator_reason("1234").is_err
    ok = validate_operator_reason("  INC-12345 operator retry  ")
    assert ok.is_ok
    assert ok.unwrap() == "INC-12345 operator retry"


@pytest.mark.unit
def test_validate_audit_resource_id_rejects_empty_or_oversized() -> None:
    assert validate_audit_resource_id(" ", field_name="id", code="BAD_ID").is_err
    assert validate_audit_resource_id("x" * 129, field_name="id", code="BAD_ID").is_err
    ok = validate_audit_resource_id("  ig_res_1 ", field_name="id", code="BAD_ID")
    assert ok.is_ok and ok.unwrap() == "ig_res_1"


@pytest.mark.unit
def test_validate_optional_run_id_enforces_safe_charset() -> None:
    assert validate_optional_run_id(None).unwrap() is None
    assert validate_optional_run_id("   ").unwrap() is None
    assert validate_optional_run_id("run_123-abc").unwrap() == "run_123-abc"
    assert validate_optional_run_id("../bad").is_err


@pytest.mark.unit
def test_require_aware_now_rejects_naive_datetime() -> None:
    assert require_aware_now(lambda: datetime(2026, 1, 1, 12, 0, 0)).is_err
    ok = require_aware_now(lambda: datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC))
    assert ok.is_ok


@pytest.mark.unit
async def test_append_operator_audit_fails_closed_when_unwired_or_failing() -> None:
    op = _make_operator()
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    unwired = await append_operator_audit(
        None,
        operator=op,
        action=PlatformAuditAction.PII_RECORD_VIEW,
        resource_type="data:consumers",
        resource_id="ig_con_1",
        reason="Audit check",
        now=now,
    )
    assert unwired.is_err and unwired.unwrap_err().code == "AUDIT_STORE_UNAVAILABLE"

    failing_store = _StubPlatformOpsStore(fail_audit=True)
    failed = await append_operator_audit(
        failing_store,
        operator=op,
        action="CUSTOM_ACTION",
        resource_type="data:consumers",
        resource_id="ig_con_1",
        reason="Audit check",
        now=now,
    )
    assert failed.is_err and failed.unwrap_err().code == "DB_DOWN"

    ok_store = _StubPlatformOpsStore()
    ok = await append_operator_audit(
        ok_store,
        operator=op,
        action=PlatformAuditAction.PII_RECORD_VIEW,
        resource_type="data:consumers",
        resource_id="ig_con_1",
        reason="Audit check",
        now=now,
        metadata={"entity_key": "consumers"},
    )
    assert ok.is_ok
    assert len(ok_store.audit_entries) == 1
    assert ok_store.audit_entries[0].metadata["entity_key"] == "consumers"


@pytest.mark.unit
def test_get_runtime_settings_returns_configured_settings_or_503() -> None:
    app = FastAPI()
    req = Request({"type": "http", "app": app, "headers": []})
    with pytest.raises(HTTPException) as exc:
        get_runtime_settings(req)
    assert exc.value.status_code == 503

    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    app.state.settings = settings
    assert get_runtime_settings(req) is settings
