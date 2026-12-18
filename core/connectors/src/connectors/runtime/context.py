"""Worker-side dependency context and shared delivery-failure mapping for connector clients."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from connections.auth import ResolvedConnectionAuth
from connections.domain import ConnectionSpec
from connections.ports import JsonMessagePublisherPort
from connectors.contracts import ConnectorClientPort
from delivery_ledger.domain import DeliveryTransportFailure
from delivery_ledger.ports import DeliveryExecutorPort
from entity_map.ports import GlobalEntityMapRepositoryPort
from http_client.ports import HttpClientPort, HttpTransportFailure, SoapClientPort
from http_client.response_parsing import is_retryable_transport_error
from seedwork import DomainError, Result
from sftp.ports import SftpTransferPort
from storage.ports import ClaimCheckPort


def utc_now() -> datetime:
    """Default aware-UTC clock injected into connector clients."""
    return datetime.now(UTC)


def to_delivery_failure(
    failure: DomainError | HttpTransportFailure,
) -> DeliveryTransportFailure:
    """Convert ``DomainError`` or ``HttpTransportFailure`` into ``DeliveryTransportFailure``."""
    if isinstance(failure, HttpTransportFailure):
        return DeliveryTransportFailure(
            error=failure.error,
            http_status_code=failure.http_status_code,
            response_payload_json=failure.response_payload_json,
            is_retryable=failure.is_retryable,
            retry_after_seconds=failure.retry_after_seconds,
            outbound_payload_uri=failure.outbound_payload_uri,
        )
    return DeliveryTransportFailure(
        error=failure,
        is_retryable=is_retryable_transport_error(failure),
    )


@dataclass(frozen=True)
class ConnectorClientBuildContext:
    """Auth-hydrated runtime ports injected into every connector client factory."""

    connection: ConnectionSpec
    resolved_auth: ResolvedConnectionAuth
    http_client: HttpClientPort
    delivery_executor: DeliveryExecutorPort
    soap_client: SoapClientPort | None = None
    claim_check_router: ClaimCheckPort | None = None
    gem_repo: GlobalEntityMapRepositoryPort | None = None
    message_publisher: JsonMessagePublisherPort | None = None
    sftp_transfer: SftpTransferPort | None = None
    clock: Callable[[], datetime] = utc_now


class ConnectorClientFactory(Protocol):
    """Callable factory signature referenced by ``ConnectorManifest.client_factory_ref``."""

    def __call__(
        self, ctx: ConnectorClientBuildContext
    ) -> Result[ConnectorClientPort, DomainError]: ...


__all__ = [
    "ConnectorClientBuildContext",
    "ConnectorClientFactory",
    "to_delivery_failure",
    "utc_now",
]
