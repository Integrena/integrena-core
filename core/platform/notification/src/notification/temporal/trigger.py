"""Temporal client trigger adapter routing CRITICAL alerts to CRITICAL queue and others to DEFAULT."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta

import structlog
from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError

from notification.domain import AlertCategory, NotificationSeverity
from notification.temporal.contracts import (
    CRITICAL_NOTIFICATION_DISPATCH_WORKFLOW_NAME,
    NOTIFICATION_DISPATCH_WORKFLOW_NAME,
    NotificationDispatchWorkflowInput,
)
from seedwork import DomainError, JsonDict, Result, TransientError, generate_id
from temporal import WorkflowTaskQueue, WorkflowTenantScopePort

logger = structlog.get_logger(__name__)

type ClientResolverFn = Callable[[], Awaitable[Result[Client, DomainError]]]


class TemporalNotificationDispatchTrigger:
    """Starts durable notification dispatch workflows with severity-aware bulkhead routing."""

    def __init__(
        self,
        *,
        client_resolver: ClientResolverFn,
        workflow_scope: WorkflowTenantScopePort | None = None,
    ) -> None:
        self._resolve_client = client_resolver
        self._workflow_scope = workflow_scope

    def _scope_workflow_id(self, raw_id: str) -> Result[str, DomainError]:
        if self._workflow_scope is None:
            return Result.ok(raw_id)
        return self._workflow_scope.format_workflow_id(raw_id)

    async def dispatch(
        self,
        *,
        event_type: str,
        category: AlertCategory,
        severity: NotificationSeverity,
        title: str,
        summary: str,
        dedup_key: str,
        idempotency_key: str,
        source_service: str,
        correlation_id: str | None = None,
        deep_link_path: str | None = None,
        payload: JsonDict | None = None,
        recipient_subject: str | None = None,
    ) -> Result[str, DomainError]:
        is_critical = severity is NotificationSeverity.CRITICAL
        workflow_name = (
            CRITICAL_NOTIFICATION_DISPATCH_WORKFLOW_NAME
            if is_critical
            else NOTIFICATION_DISPATCH_WORKFLOW_NAME
        )
        task_queue = (
            WorkflowTaskQueue.CRITICAL.value if is_critical else WorkflowTaskQueue.DEFAULT.value
        )
        raw_workflow_id = f"ntf-{idempotency_key[:48]}"
        wf_id_res = self._scope_workflow_id(raw_workflow_id)
        if wf_id_res.is_err:
            return Result.fail(wf_id_res.unwrap_err())
        workflow_id = wf_id_res.unwrap()
        scalar_payload: dict[str, str | int | float | bool | None] = {}
        if payload:
            for k, v in payload.items():
                if isinstance(v, (str, int, float, bool)) or v is None:
                    scalar_payload[k] = v
                else:
                    scalar_payload[k] = str(v)

        wf_input = NotificationDispatchWorkflowInput(
            event_type=event_type,
            category=category.value,
            severity=severity.value,
            title=title,
            summary=summary,
            dedup_key=dedup_key,
            idempotency_key=idempotency_key,
            source_service=source_service,
            correlation_id=correlation_id,
            deep_link_path=deep_link_path,
            payload=scalar_payload,
            recipient_subject=recipient_subject,
        )
        return await self._start_workflow(
            workflow_name=workflow_name,
            workflow_id=workflow_id,
            task_queue=task_queue,
            wf_input=wf_input,
        )

    async def dispatch_delivery_retry(
        self,
        *,
        delivery_id: str,
        severity: NotificationSeverity,
    ) -> Result[str, DomainError]:
        is_critical = severity is NotificationSeverity.CRITICAL
        workflow_name = (
            CRITICAL_NOTIFICATION_DISPATCH_WORKFLOW_NAME
            if is_critical
            else NOTIFICATION_DISPATCH_WORKFLOW_NAME
        )
        task_queue = (
            WorkflowTaskQueue.CRITICAL.value if is_critical else WorkflowTaskQueue.DEFAULT.value
        )
        raw_workflow_id = f"ntf-retry-{delivery_id}-{generate_id('rtry')}"
        wf_id_res = self._scope_workflow_id(raw_workflow_id)
        if wf_id_res.is_err:
            return Result.fail(wf_id_res.unwrap_err())
        workflow_id = wf_id_res.unwrap()
        wf_input = NotificationDispatchWorkflowInput(
            severity=severity.value,
            retry_delivery_id=delivery_id,
        )
        return await self._start_workflow(
            workflow_name=workflow_name,
            workflow_id=workflow_id,
            task_queue=task_queue,
            wf_input=wf_input,
        )

    async def _start_workflow(
        self,
        *,
        workflow_name: str,
        workflow_id: str,
        task_queue: str,
        wf_input: NotificationDispatchWorkflowInput,
    ) -> Result[str, DomainError]:
        client_res = await self._resolve_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        client = client_res.unwrap()
        try:
            await client.start_workflow(
                workflow_name,
                wf_input,
                id=workflow_id,
                task_queue=task_queue,
                id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
                rpc_timeout=timedelta(seconds=10),
            )
        except WorkflowAlreadyStartedError:
            logger.info(
                "notification_workflow_already_started",
                workflow_id=workflow_id,
                workflow_name=workflow_name,
            )
            return Result.ok(workflow_id)
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            logger.exception(
                "notification_workflow_dispatch_failed",
                workflow_id=workflow_id,
                workflow_name=workflow_name,
                error=str(exc),
            )
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal Server is unavailable for notification dispatch.",
                    remediation_hint="Verify Temporal Server connectivity and retry.",
                )
            )
        return Result.ok(workflow_id)
