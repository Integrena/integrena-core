"""Persistent zero-socket ASGI HttpClientPort adapter for simulator FastAPI apps."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from types import TracebackType

import httpx
from fastapi import FastAPI

from canonical import DomainError, JsonDict, Result
from connectors.ports.outbound import HttpResponseSnapshot
from connectors.transports.http_retry import parse_retry_after_seconds

_MAX_SIMULATOR_RETRY_AFTER_SECONDS = 86_400.0


def _parse_retry_after_seconds(headers: Mapping[str, str]) -> float | None:
    for key, value in headers.items():
        if key.lower() == "retry-after":
            return parse_retry_after_seconds(
                value,
                max_wait_seconds=_MAX_SIMULATOR_RETRY_AFTER_SECONDS,
            )
    return None


class AsgiHttpClientAdapter:
    """Persistent ``HttpClientPort`` over a FastAPI ASGI app via one reusable ``httpx.AsyncClient``.

    Lazily initializes its ``httpx.ASGITransport`` + ``httpx.AsyncClient`` on first request
    (so unused instances never trigger ``ResourceWarning``), and reuses it across calls to avoid
    per-call allocation overhead under 500K-event storm benchmarks. Call ``await adapter.aclose()``
    or use ``async with AsgiHttpClientAdapter(app) as client:`` for clean shutdown.
    """

    def __init__(self, app: FastAPI, *, base_url: str = "http://simulator.local") -> None:
        self._app = app
        self._base_url = base_url.rstrip("/")
        self._transport: httpx.ASGITransport | None = None
        self._client: httpx.AsyncClient | None = None
        self._closed = False

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._transport = httpx.ASGITransport(app=self._app)
            self._client = httpx.AsyncClient(
                transport=self._transport,
                base_url=self._base_url,
            )
        return self._client

    async def __aenter__(self) -> AsgiHttpClientAdapter:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close the underlying AsyncClient cleanly to prevent ResourceWarnings."""
        if not self._closed:
            self._closed = True
            if self._client is not None:
                await self._client.aclose()

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        if self._closed:
            return Result.fail(
                DomainError(
                    code="SIMULATOR_HTTP_CLIENT_CLOSED",
                    message="AsgiHttpClientAdapter has been closed and cannot execute requests.",
                    remediation_hint="Keep the adapter open while simulator requests are in flight.",
                    retryable=False,
                )
            )
        if json_body is not None and (content is not None or content_factory is not None):
            return Result.fail(
                DomainError(
                    code="SIMULATOR_HTTP_AMBIGUOUS_BODY",
                    message="Cannot supply both json_body and raw content/content_factory.",
                    remediation_hint="Pass either json_body or content/content_factory, not both.",
                    retryable=False,
                )
            )
        body_bytes = content_factory() if content_factory is not None else content
        try:
            response = await self._get_client().request(
                method=method,
                url=url,
                headers=dict(headers) if headers is not None else None,
                json=json_body,
                content=body_bytes,
                params=dict(params) if params is not None else None,
            )
        except httpx.HTTPError as exc:
            return Result.fail(
                DomainError(
                    code="SIMULATOR_HTTP_TRANSPORT_ERROR",
                    message=f"ASGI simulator transport failed for {method} {url}: {exc}",
                    remediation_hint="Verify the simulator ASGI route and request payload.",
                    retryable=True,
                )
            )

        resp_headers = dict(response.headers.items())
        return Result.ok(
            HttpResponseSnapshot(
                status_code=response.status_code,
                headers=resp_headers,
                body_bytes=response.content,
                url=str(response.url),
                attempts=1,
                retry_after_seconds=_parse_retry_after_seconds(resp_headers),
            )
        )
