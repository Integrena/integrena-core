"""Repository Protocol for Unified Inbound Webhook Endpoints and multiplexed Event Routes."""

from __future__ import annotations

from typing import Protocol

from seedwork import DomainError, Result
from webhooks.domain import WebhookEndpoint, WebhookEventRoute


class WebhookEndpointRepositoryPort(Protocol):
    """Repository port for Unified Inbound Webhook Endpoints and multiplexed Event Routes."""

    async def list_endpoints(
        self,
        *,
        bound_connection_id: str | None = None,
    ) -> tuple[WebhookEndpoint, ...]: ...

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None: ...

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None: ...

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]: ...

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]: ...

    async def save_route(
        self, route: WebhookEventRoute
    ) -> Result[WebhookEventRoute, DomainError]: ...

    async def delete_route(
        self, *, endpoint_id: str, route_id: str
    ) -> Result[bool, DomainError]: ...
