"""Co-located query use case listing WebhookEndpoints."""

from __future__ import annotations

from api.application.webhooks._shared import store_unavailable
from seedwork import DomainError, Result
from webhooks import WebhookEndpoint, WebhookEndpointRepositoryPort


class ListWebhookEndpointsUseCase:
    def __init__(self, *, webhook_endpoint_repo: WebhookEndpointRepositoryPort | None) -> None:
        self._repo = webhook_endpoint_repo

    async def execute(
        self, *, bound_connection_id: str | None = None
    ) -> Result[tuple[WebhookEndpoint, ...], DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        return Result.ok(await self._repo.list_endpoints(bound_connection_id=bound_connection_id))
