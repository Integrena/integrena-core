"""Reusable REST protocol connector client parameterized by vendor path conventions."""

from __future__ import annotations

import re
from collections.abc import Mapping
from types import MappingProxyType
from urllib.parse import quote

from connectors.contracts import (
    MAX_DECLARATIVE_PAGE_SIZE,
    WireBatchDispatchRequest,
    WireEntityPage,
    WireOperationReceipt,
    WireOperationRequest,
)
from connectors.runtime.context import ConnectorClientBuildContext
from connectors.runtime.headers import resolve_relative_endpoint
from connectors.runtime.rest_dispatch import (
    execute_claim_check_rest_batch,
    execute_idempotent_rest_post,
)
from http_client.response_parsing import (
    build_http_status_failure,
    is_success_http_status,
    try_parse_json_dict,
    validate_endpoint_url_format,
)
from seedwork import DomainError, Result, ValidationError

_ENTITY_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


class RestProtocolConnectorClient:
    """DRY REST connector client implementing ``ConnectorClientPort`` for REST protocol vendors."""

    def __init__(
        self,
        *,
        vendor: str,
        ctx: ConnectorClientBuildContext,
        operation_paths: Mapping[str, str] = MappingProxyType({}),
        default_operation_prefix: str = "/v1",
        batch_path: str = "/v1/batches",
        health_path: str = "/health",
    ) -> None:
        self._vendor = vendor
        self._ctx = ctx
        self._base_url = validate_endpoint_url_format(
            ctx.connection.endpoint_url, field_name="endpoint_url"
        )
        self._operation_paths: Mapping[str, str] = MappingProxyType(dict(operation_paths))
        self._default_operation_prefix = default_operation_prefix.rstrip("/")
        self._batch_path = batch_path
        self._health_path = health_path

    @property
    def vendor(self) -> str:
        return self._vendor

    async def check_connection(self) -> Result[str, DomainError]:
        url_res = resolve_relative_endpoint(self._base_url, self._health_path)
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())
        resp_res = await self._ctx.http_client.request(
            "GET",
            url_res.unwrap(),
            headers=dict(self._ctx.resolved_auth.headers),
        )
        if resp_res.is_err:
            return Result.fail(resp_res.unwrap_err())
        snap = resp_res.unwrap()
        if not is_success_http_status(snap.status_code):
            return Result.fail(
                build_http_status_failure(
                    error_code_prefix=f"CONNECTOR_{self._vendor.upper()}",
                    target_label=f"{self._vendor} health",
                    snapshot=snap,
                    resp_json=try_parse_json_dict(snap.body_bytes),
                ).error
            )
        return Result.ok(f"HTTP {snap.status_code} OK ({self._vendor})")

    async def fetch_entity_page(
        self,
        entity_name: str,
        *,
        cursor: str | None = None,
        page_size: int = 100,
    ) -> Result[WireEntityPage, DomainError]:
        clean = entity_name.strip()
        if not clean or not _ENTITY_NAME_RE.fullmatch(clean):
            return Result.fail(
                ValidationError(
                    code="INVALID_ENTITY_NAME",
                    message=f"Entity name '{entity_name}' is invalid.",
                    remediation_hint="Provide a safe source entity identifier.",
                )
            )
        if isinstance(page_size, bool) or page_size <= 0 or page_size > MAX_DECLARATIVE_PAGE_SIZE:
            return Result.fail(
                ValidationError(
                    code="INVALID_PAGE_SIZE",
                    message=f"page_size must be between 1 and {MAX_DECLARATIVE_PAGE_SIZE}.",
                    remediation_hint="Provide a bounded positive integer page_size.",
                )
            )
        url_res = resolve_relative_endpoint(
            self._base_url, f"/discovery/entities/{quote(clean, safe='')}"
        )
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())
        params: dict[str, str] = {"limit": str(page_size)}
        if cursor and cursor.strip():
            params["cursor"] = cursor.strip()
        resp_res = await self._ctx.http_client.request(
            "GET",
            url_res.unwrap(),
            headers=dict(self._ctx.resolved_auth.headers),
            params=params,
        )
        if resp_res.is_err:
            return Result.fail(resp_res.unwrap_err())
        snap = resp_res.unwrap()
        if not is_success_http_status(snap.status_code):
            return Result.fail(
                build_http_status_failure(
                    error_code_prefix=f"CONNECTOR_{self._vendor.upper()}",
                    target_label=f"{self._vendor} entity '{clean}'",
                    snapshot=snap,
                    resp_json=try_parse_json_dict(snap.body_bytes),
                ).error
            )
        parsed = try_parse_json_dict(snap.body_bytes)
        raw = parsed.get("records")
        records = tuple(r for r in raw if isinstance(r, dict)) if isinstance(raw, list) else ()
        next_cursor = parsed.get("next_cursor")
        cursor_str = (
            str(next_cursor).strip()
            if isinstance(next_cursor, str) and next_cursor.strip()
            else None
        )
        has_more = bool(parsed.get("has_more", cursor_str is not None))
        if cursor and cursor_str is not None and cursor_str == cursor.strip():
            cursor_str = None
            has_more = False
        return Result.ok(
            WireEntityPage(
                entity_name=clean,
                records=records,
                next_cursor=cursor_str,
                has_more=has_more,
            )
        )

    async def execute_operation(
        self, request: WireOperationRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        mapped_path = (
            request.endpoint_path
            or self._operation_paths.get(request.operation_name)
            or f"{self._default_operation_prefix}/{request.operation_name}"
        )
        url_res = resolve_relative_endpoint(self._base_url, mapped_path)
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())
        return await execute_idempotent_rest_post(
            vendor=self._vendor,
            endpoint_url=url_res.unwrap(),
            http_client=self._ctx.http_client,
            delivery_executor=self._ctx.delivery_executor,
            request=request,
            auth_headers=self._ctx.resolved_auth.headers,
            clock=self._ctx.clock,
        )

    async def deliver_batch(
        self, request: WireBatchDispatchRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        if self._ctx.claim_check_router is None:
            return Result.fail(
                ValidationError(
                    code="CLAIM_CHECK_ROUTER_UNAVAILABLE",
                    message=f"ClaimCheckPort is required for batch delivery on '{self._vendor}'.",
                    remediation_hint="Inject ClaimCheckPort into ConnectorClientRegistry.",
                )
            )
        url_res = resolve_relative_endpoint(self._base_url, self._batch_path)
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())
        return await execute_claim_check_rest_batch(
            vendor=self._vendor,
            endpoint_url=url_res.unwrap(),
            http_client=self._ctx.http_client,
            claim_check_router=self._ctx.claim_check_router,
            delivery_executor=self._ctx.delivery_executor,
            request=request,
            auth_headers=self._ctx.resolved_auth.headers,
            clock=self._ctx.clock,
        )


__all__ = ["RestProtocolConnectorClient"]
