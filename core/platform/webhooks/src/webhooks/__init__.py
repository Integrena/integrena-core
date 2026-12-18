"""Platform Webhooks capability: unified inbound gateway endpoints & multiplexed event routes."""

from webhooks.adapters import (
    DatabaseProviderWebhookEndpointRepository,
    SqlAlchemyWebhookEndpointRepository,
    webhook_endpoint_to_domain,
    webhook_endpoint_to_record,
    webhook_route_to_domain,
    webhook_route_to_record,
)
from webhooks.domain import (
    BODY_EVENT_CANDIDATES,
    HEADER_EVENT_CANDIDATES,
    QUERY_EVENT_CANDIDATES,
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
    WebhookIdPrefix,
    resolve_event_discriminator,
)
from webhooks.models import WebhookEndpointRecord, WebhookEventRouteRecord
from webhooks.ports import (
    WebhookEndpointRepositoryPort,
    WebhookIngressDirectoryPort,
    WebhookTenantBindingDto,
)

__all__ = [
    "BODY_EVENT_CANDIDATES",
    "HEADER_EVENT_CANDIDATES",
    "QUERY_EVENT_CANDIDATES",
    "DatabaseProviderWebhookEndpointRepository",
    "PayloadSemantic",
    "SqlAlchemyWebhookEndpointRepository",
    "VerificationStrategy",
    "WebhookDispatchMode",
    "WebhookEndpoint",
    "WebhookEndpointRecord",
    "WebhookEndpointRepositoryPort",
    "WebhookEventRoute",
    "WebhookEventRouteRecord",
    "WebhookIdPrefix",
    "WebhookIngressDirectoryPort",
    "WebhookTenantBindingDto",
    "resolve_event_discriminator",
    "webhook_endpoint_to_domain",
    "webhook_endpoint_to_record",
    "webhook_route_to_domain",
    "webhook_route_to_record",
]
