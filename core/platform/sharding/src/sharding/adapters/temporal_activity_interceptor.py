"""Non-sandboxed Temporal Activity Inbound Interceptor restoring active ``TenantContext``."""

from __future__ import annotations

from temporalio.converter import DataConverter
from temporalio.exceptions import ApplicationError
from temporalio.worker import (
    ActivityInboundInterceptor,
    ExecuteActivityInput,
    Interceptor,
)

from sharding.domain.constants import TEMPORAL_TENANT_HEADER
from sharding.domain.context import TenantContext, bound_tenant_context


class _TenantActivityInboundInterceptor(ActivityInboundInterceptor):
    def __init__(self, next_interceptor: ActivityInboundInterceptor, *, app_slug: str) -> None:
        super().__init__(next_interceptor)
        self._app_slug = app_slug

    async def execute_activity(self, input: ExecuteActivityInput) -> object:
        payload = input.headers.get(TEMPORAL_TENANT_HEADER)
        if payload is None:
            raise ApplicationError(
                "Multi-tenant Temporal activity missing required tenant header.",
                type="MISSING_TENANT_CONTEXT",
                non_retryable=True,
            )
        decoded: object = DataConverter.default.payload_converter.from_payload(payload)
        if not isinstance(decoded, str) or not decoded.strip():
            raise ApplicationError(
                "Multi-tenant Temporal activity received invalid tenant header payload.",
                type="INVALID_TENANT_ID",
                non_retryable=True,
            )
        try:
            ctx = TenantContext(tenant_id=decoded, app_slug=self._app_slug)
        except ValueError as exc:
            raise ApplicationError(
                str(exc),
                type="INVALID_TENANT_ID",
                non_retryable=True,
            ) from exc
        with bound_tenant_context(ctx):
            return await self.next.execute_activity(input)


class TenantContextActivityInterceptor(Interceptor):
    """Temporal Worker Activity Interceptor restoring ``TenantContext`` outside workflow sandbox."""

    def __init__(self, *, app_slug: str = "platform") -> None:
        self._app_slug = app_slug

    def intercept_activity(self, next: ActivityInboundInterceptor) -> ActivityInboundInterceptor:
        return _TenantActivityInboundInterceptor(next, app_slug=self._app_slug)
