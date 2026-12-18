"""Stateless Itron Enterprise Edition (IEE) SOAP + Claim-Check connector client."""

from __future__ import annotations

from connectors.contracts import (
    ConnectorClientPort,
    WireBatchDispatchRequest,
    WireEntityPage,
    WireOperationReceipt,
    WireOperationRequest,
)
from connectors.runtime.context import ConnectorClientBuildContext
from connectors.runtime.soap_dispatch import (
    execute_claim_check_soap_batch,
    execute_idempotent_soap_operation,
    payload_to_soap_elements,
)
from http_client.response_parsing import validate_endpoint_url_format
from seedwork import DomainError, Result, ValidationError

_IEE_IMPORT_NS = "http://www.itron.com/mdm/readingimport/2008/04"
_IEE_ERROR_TAGS: frozenset[str] = frozenset(
    {"error", "errors", "faultmessage", "errorobject", "errorstring"}
)
_IEE_ACK_TAGS: tuple[str, ...] = ("ImportJobId", "JobId", "TransactionId", "CorrelationId")


class ItronEeConnectorClient:
    """Itron IEE SOAP/XML + Claim-Check client implementing ``ConnectorClientPort``."""

    def __init__(self, *, ctx: ConnectorClientBuildContext) -> None:
        self._ctx = ctx
        self._endpoint_url = validate_endpoint_url_format(
            ctx.connection.endpoint_url, field_name="endpoint_url"
        )

    @property
    def vendor(self) -> str:
        return "itron_ee"

    async def check_connection(self) -> Result[str, DomainError]:
        if self._ctx.soap_client is None:
            return Result.fail(
                ValidationError(
                    code="SOAP_CLIENT_UNAVAILABLE",
                    message="SoapClientPort is required for Itron IEE connector.",
                    remediation_hint="Inject SoapClientPort into ConnectorClientRegistry.",
                )
            )
        return Result.ok(f"SOAP READY ({self._endpoint_url})")

    async def fetch_entity_page(
        self,
        entity_name: str,
        *,
        cursor: str | None = None,
        page_size: int = 100,
    ) -> Result[WireEntityPage, DomainError]:
        _ = (entity_name, cursor, page_size)
        return Result.fail(
            ValidationError(
                code="SOAP_ENTITY_PAGINATION_UNSUPPORTED",
                message="Itron IEE SOAP connector does not support REST entity pagination.",
                remediation_hint="Use deliver_batch or execute_operation for IEE SOAP calls.",
            )
        )

    async def execute_operation(
        self, request: WireOperationRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        if self._ctx.soap_client is None:
            return Result.fail(
                ValidationError(
                    code="SOAP_CLIENT_UNAVAILABLE",
                    message="SoapClientPort is required for Itron IEE SOAP operations.",
                    remediation_hint="Inject SoapClientPort into ConnectorClientRegistry.",
                )
            )
        body_res = payload_to_soap_elements(request.payload)
        if body_res.is_err:
            return Result.fail(body_res.unwrap_err())
        return await execute_idempotent_soap_operation(
            vendor=self.vendor,
            endpoint_url=self._endpoint_url,
            service_namespace=_IEE_IMPORT_NS,
            soap_client=self._ctx.soap_client,
            delivery_executor=self._ctx.delivery_executor,
            request=request,
            body_elements=body_res.unwrap(),
            error_tag_names=_IEE_ERROR_TAGS,
            ack_id_tag_names=_IEE_ACK_TAGS,
            auth_headers=self._ctx.resolved_auth.headers,
            clock=self._ctx.clock,
        )

    async def deliver_batch(
        self, request: WireBatchDispatchRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        if self._ctx.soap_client is None:
            return Result.fail(
                ValidationError(
                    code="SOAP_CLIENT_UNAVAILABLE",
                    message="SoapClientPort is required for Itron IEE batch delivery.",
                    remediation_hint="Inject SoapClientPort into ConnectorClientRegistry.",
                )
            )
        if self._ctx.claim_check_router is None:
            return Result.fail(
                ValidationError(
                    code="CLAIM_CHECK_ROUTER_UNAVAILABLE",
                    message="ClaimCheckPort is required for Itron IEE batch delivery.",
                    remediation_hint="Inject ClaimCheckPort into ConnectorClientRegistry.",
                )
            )
        return await execute_claim_check_soap_batch(
            vendor=self.vendor,
            endpoint_url=self._endpoint_url,
            service_namespace=_IEE_IMPORT_NS,
            operation_name="ImportReadingBatch",
            soap_client=self._ctx.soap_client,
            claim_check_router=self._ctx.claim_check_router,
            delivery_executor=self._ctx.delivery_executor,
            request=request,
            error_tag_names=_IEE_ERROR_TAGS,
            ack_id_tag_names=_IEE_ACK_TAGS,
            auth_headers=self._ctx.resolved_auth.headers,
            clock=self._ctx.clock,
        )


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.itron_ee.manifest``."""
    return Result.ok(ItronEeConnectorClient(ctx=ctx))


__all__ = ["ItronEeConnectorClient", "build_client"]
