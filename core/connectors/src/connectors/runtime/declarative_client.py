"""Generic DeclarativeHttpConnectorClient executing any manifest with DeclarativeHttpSpec."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from types import MappingProxyType
from urllib.parse import quote

from connectors.contracts import (
    MAX_DECLARATIVE_PAGE_SIZE,
    ConnectorManifest,
    DeclarativeHttpSpec,
    HttpActionSpec,
    PaginationConfig,
    PaginationType,
    WireBatchDispatchRequest,
    WireEntityPage,
    WireOperationReceipt,
    WireOperationRequest,
)
from connectors.runtime.context import ConnectorClientBuildContext
from connectors.runtime.headers import merge_outbound_headers, resolve_relative_endpoint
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
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError

_ENTITY_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def _apply_cursor_params(
    params: dict[str, str], pg: PaginationConfig, cursor: str | None, limit: int
) -> None:
    params[pg.limit_param] = str(limit)
    if cursor and cursor.strip():
        params[pg.cursor_param] = cursor.strip()


def _apply_offset_params(
    params: dict[str, str], pg: PaginationConfig, cursor: str | None, limit: int
) -> None:
    params[pg.limit_param] = str(limit)
    if cursor and cursor.strip():
        params[pg.offset_param] = cursor.strip()


def _apply_page_params(
    params: dict[str, str], pg: PaginationConfig, cursor: str | None, limit: int
) -> None:
    params[pg.limit_param] = str(limit)
    if cursor and cursor.strip():
        params[pg.page_param] = cursor.strip()


def _apply_none_params(
    params: dict[str, str], _pg: PaginationConfig, cursor: str | None, _limit: int
) -> None:
    if cursor and cursor.strip():
        params["cursor"] = cursor.strip()


_PAGINATION_APPLIERS: Mapping[
    PaginationType, Callable[[dict[str, str], PaginationConfig, str | None, int], None]
] = MappingProxyType(
    {
        PaginationType.CURSOR: _apply_cursor_params,
        PaginationType.OFFSET: _apply_offset_params,
        PaginationType.PAGE: _apply_page_params,
        PaginationType.NONE: _apply_none_params,
    }
)


def _extract_dot_path(payload: object, dotted_path: str | None) -> object | None:
    if not dotted_path:
        return None
    current: object = payload
    for segment in dotted_path.split("."):
        if isinstance(current, dict):
            current = current.get(segment)
        elif isinstance(current, list):
            try:
                idx = int(segment)
            except ValueError:
                return None
            if idx < -len(current) or idx >= len(current):
                return None
            current = current[idx]
        else:
            return None
    return current


def _extract_records(
    parsed_body: object, *, response_records_path: str | None
) -> tuple[JsonDict, ...]:
    raw: object
    if response_records_path:
        raw = _extract_dot_path(parsed_body, response_records_path)
    else:
        raw = parsed_body if isinstance(parsed_body, list) else None
    if raw is None and isinstance(parsed_body, dict):
        for fallback_key in ("records", "data", "items", "value"):
            candidate = parsed_body.get(fallback_key)
            if isinstance(candidate, list):
                raw = candidate
                break
        nested = parsed_body.get("d")
        if raw is None and isinstance(nested, dict) and isinstance(nested.get("results"), list):
            raw = nested["results"]
    if not isinstance(raw, list):
        return ()
    return tuple(item for item in raw if isinstance(item, dict))


def _extract_next_cursor(
    parsed_body: object, *, response_cursor_path: str | None
) -> tuple[str | None, bool]:
    raw_cursor = (
        _extract_dot_path(parsed_body, response_cursor_path)
        if response_cursor_path
        else (parsed_body.get("next_cursor") if isinstance(parsed_body, dict) else None)
    )
    cursor_str = (
        str(raw_cursor).strip() if raw_cursor is not None and str(raw_cursor).strip() else None
    )
    has_more_flag = (
        bool(parsed_body.get("has_more"))
        if isinstance(parsed_body, dict) and "has_more" in parsed_body
        else (cursor_str is not None)
    )
    return cursor_str, has_more_flag


class DeclarativeHttpConnectorClient:
    """Manifest-driven REST client enabling zero-code SaaS and enterprise REST connectors."""

    def __init__(
        self,
        *,
        manifest: ConnectorManifest,
        spec: DeclarativeHttpSpec,
        ctx: ConnectorClientBuildContext,
    ) -> None:
        self._manifest = manifest
        self._spec = spec
        self._ctx = ctx
        self._base_url = validate_endpoint_url_format(
            ctx.connection.endpoint_url, field_name="endpoint_url"
        )

    @property
    def vendor(self) -> str:
        return self._manifest.vendor

    async def check_connection(self) -> Result[str, DomainError]:
        check = self._spec.check_action or HttpActionSpec(path="/health", method="GET")
        url_res = resolve_relative_endpoint(self._base_url, check.path)
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())
        hdr_res = merge_outbound_headers(
            base_headers={},
            auth_headers=self._ctx.resolved_auth.headers,
            untrusted_headers=check.headers,
        )
        if hdr_res.is_err:
            return Result.fail(hdr_res.unwrap_err())
        resp_res = await self._ctx.http_client.request(
            check.method,
            url_res.unwrap(),
            headers=hdr_res.unwrap(),
            params=dict(check.query_params) or None,
        )
        if resp_res.is_err:
            return Result.fail(resp_res.unwrap_err())
        snap = resp_res.unwrap()
        if not is_success_http_status(snap.status_code):
            return Result.fail(
                build_http_status_failure(
                    error_code_prefix=f"CONNECTOR_{self.vendor.upper()}",
                    target_label=f"{self.vendor} health probe",
                    snapshot=snap,
                    resp_json=try_parse_json_dict(snap.body_bytes),
                ).error
            )
        return Result.ok(f"HTTP {snap.status_code} OK ({self.vendor})")

    async def fetch_entity_page(
        self,
        entity_name: str,
        *,
        cursor: str | None = None,
        page_size: int = 100,
    ) -> Result[WireEntityPage, DomainError]:
        clean_entity = entity_name.strip()
        if not clean_entity or not _ENTITY_NAME_RE.fullmatch(clean_entity):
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
        action = self._spec.streams.get(clean_entity)
        if action is None:
            tpl = self._spec.default_entity_path_template
            if tpl is None:
                return Result.fail(
                    NotFoundError(
                        code="STREAM_NOT_FOUND",
                        message=f"Connector '{self.vendor}' does not declare stream '{clean_entity}'.",
                        remediation_hint="Verify the stream name in the connector manifest.",
                    )
                )
            resolved_path = tpl.format(entity_name=quote(clean_entity, safe=""))
            action = HttpActionSpec(path=resolved_path, method="GET")

        url_res = resolve_relative_endpoint(self._base_url, action.path)
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())

        params = dict(action.query_params)
        pg = action.pagination
        effective_limit = min(page_size, pg.page_size)
        _PAGINATION_APPLIERS[pg.pagination_type](params, pg, cursor, effective_limit)

        hdr_res = merge_outbound_headers(
            base_headers={},
            auth_headers=self._ctx.resolved_auth.headers,
            untrusted_headers=action.headers,
        )
        if hdr_res.is_err:
            return Result.fail(hdr_res.unwrap_err())

        resp_res = await self._ctx.http_client.request(
            action.method,
            url_res.unwrap(),
            headers=hdr_res.unwrap(),
            params=params or None,
        )
        if resp_res.is_err:
            return Result.fail(resp_res.unwrap_err())
        snap = resp_res.unwrap()
        if not is_success_http_status(snap.status_code):
            return Result.fail(
                build_http_status_failure(
                    error_code_prefix=f"CONNECTOR_{self.vendor.upper()}",
                    target_label=f"{self.vendor} stream '{clean_entity}'",
                    snapshot=snap,
                    resp_json=try_parse_json_dict(snap.body_bytes),
                ).error
            )
        try:
            parsed: object = json.loads(snap.body_bytes.decode("utf-8"))
        except RecursionError:
            return Result.fail(
                ValidationError(
                    code="JSON_DEPTH_EXCEEDED",
                    message=(
                        f"Connector '{self.vendor}' returned excessively nested JSON for '{clean_entity}'."
                    ),
                    remediation_hint="Limit JSON nesting depth returned by the upstream API.",
                )
            )
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_JSON_RESPONSE",
                    message=(
                        f"Connector '{self.vendor}' returned non-JSON payload for '{clean_entity}': {exc}"
                    ),
                    remediation_hint="Verify the remote endpoint returns UTF-8 JSON.",
                )
            )
        records = _extract_records(parsed, response_records_path=action.response_records_path)
        next_cursor, has_more = _extract_next_cursor(
            parsed, response_cursor_path=action.response_cursor_path
        )
        if cursor and next_cursor is not None and next_cursor == cursor.strip():
            next_cursor = None
            has_more = False
        return Result.ok(
            WireEntityPage(
                entity_name=clean_entity,
                records=records,
                next_cursor=next_cursor,
                has_more=has_more,
            )
        )

    async def execute_operation(
        self, request: WireOperationRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        write_action = self._spec.write_actions.get(request.operation_name)
        target_path = write_action.path if write_action is not None else request.endpoint_path
        if target_path is None:
            return Result.fail(
                NotFoundError(
                    code="WRITE_ACTION_NOT_FOUND",
                    message=(
                        f"Connector '{self.vendor}' has no write_action '{request.operation_name}' "
                        "and no explicit endpoint_path was supplied."
                    ),
                    remediation_hint=(
                        "Declare the action in DeclarativeHttpSpec.write_actions or pass endpoint_path."
                    ),
                )
            )
        url_res = resolve_relative_endpoint(self._base_url, target_path)
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())
        method = write_action.method if write_action is not None else "POST"
        action_hdr_res = merge_outbound_headers(
            base_headers={},
            auth_headers=self._ctx.resolved_auth.headers,
            untrusted_headers=write_action.headers if write_action is not None else None,
        )
        if action_hdr_res.is_err:
            return Result.fail(action_hdr_res.unwrap_err())
        return await execute_idempotent_rest_post(
            vendor=self.vendor,
            endpoint_url=url_res.unwrap(),
            http_client=self._ctx.http_client,
            delivery_executor=self._ctx.delivery_executor,
            request=request,
            auth_headers=action_hdr_res.unwrap(),
            method=method,
            clock=self._ctx.clock,
        )

    async def deliver_batch(
        self, request: WireBatchDispatchRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        if self._ctx.claim_check_router is None:
            return Result.fail(
                ValidationError(
                    code="CLAIM_CHECK_ROUTER_UNAVAILABLE",
                    message=f"ClaimCheckPort is required for batch delivery on '{self.vendor}'.",
                    remediation_hint="Inject ClaimCheckPort into ConnectorClientBuildContext.",
                )
            )
        return await execute_claim_check_rest_batch(
            vendor=self.vendor,
            endpoint_url=self._base_url,
            http_client=self._ctx.http_client,
            claim_check_router=self._ctx.claim_check_router,
            delivery_executor=self._ctx.delivery_executor,
            request=request,
            auth_headers=self._ctx.resolved_auth.headers,
            clock=self._ctx.clock,
        )


__all__ = ["DeclarativeHttpConnectorClient"]
