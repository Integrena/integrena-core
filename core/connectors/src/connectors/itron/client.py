"""Stateless Itron OpenWay MultiSpeak 4.1 SOAP connector client."""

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
    execute_idempotent_soap_operation,
    payload_to_soap_elements,
)
from http_client.ports import SoapElement
from http_client.response_parsing import validate_endpoint_url_format
from seedwork import DomainError, Result, ValidationError

_MULTISPEAK_MR_NS = "http://www.multispeak.org/Version_4.1_Release"
_MULTISPEAK_ERROR_TAGS: frozenset[str] = frozenset({"errorobject", "errorstring", "error"})
_MULTISPEAK_ACK_TAGS: tuple[str, ...] = (
    "transactionID",
    "objectID",
    "requestID",
    "jobID",
    "responseCode",
)
_MULTISPEAK_CUSTOM_HEADERS: tuple[SoapElement, ...] = (
    SoapElement(
        tag="MultiSpeakMsgHeader",
        attributes=(("Version", "4.1"), ("AppName", "IntegrenaCore")),
    ),
)


class ItronConnectorClient:
    """MultiSpeak 4.1 SOAP client for Itron OpenWay / Riva implementing ``ConnectorClientPort``."""

    def __init__(self, *, ctx: ConnectorClientBuildContext) -> None:
        self._ctx = ctx
        self._endpoint_url = validate_endpoint_url_format(
            ctx.connection.endpoint_url, field_name="endpoint_url"
        )

    @property
    def vendor(self) -> str:
        return "itron"

    async def check_connection(self) -> Result[str, DomainError]:
        if self._ctx.soap_client is None:
            return Result.fail(
                ValidationError(
                    code="SOAP_CLIENT_UNAVAILABLE",
                    message="SoapClientPort is required for Itron OpenWay connector.",
                    remediation_hint="Inject SoapClientPort into ConnectorClientRegistry.",
                )
            )
        return Result.ok(f"MULTISPEAK SOAP READY ({self._endpoint_url})")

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
                message="Itron MultiSpeak SOAP connector does not support REST entity pagination.",
                remediation_hint="Use execute_operation for MultiSpeak SOAP extract/control calls.",
            )
        )

    async def execute_operation(
        self, request: WireOperationRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        if self._ctx.soap_client is None:
            return Result.fail(
                ValidationError(
                    code="SOAP_CLIENT_UNAVAILABLE",
                    message="SoapClientPort is required for Itron MultiSpeak SOAP operations.",
                    remediation_hint="Inject SoapClientPort into ConnectorClientRegistry.",
                )
            )
        body_res = payload_to_soap_elements(request.payload)
        if body_res.is_err:
            return Result.fail(body_res.unwrap_err())
        return await execute_idempotent_soap_operation(
            vendor=self.vendor,
            endpoint_url=self._endpoint_url,
            service_namespace=_MULTISPEAK_MR_NS,
            soap_client=self._ctx.soap_client,
            delivery_executor=self._ctx.delivery_executor,
            request=request,
            body_elements=body_res.unwrap(),
            custom_headers=_MULTISPEAK_CUSTOM_HEADERS,
            error_tag_names=_MULTISPEAK_ERROR_TAGS,
            ack_id_tag_names=_MULTISPEAK_ACK_TAGS,
            auth_headers=self._ctx.resolved_auth.headers,
            clock=self._ctx.clock,
        )

    async def deliver_batch(
        self, request: WireBatchDispatchRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        _ = request
        return Result.fail(
            ValidationError(
                code="ITRON_BULK_BATCH_UNSUPPORTED",
                message="Itron OpenWay HES uses MultiSpeak SOAP operations rather than bulk batch delivery.",
                remediation_hint="Use execute_operation with a MultiSpeak operation name.",
            )
        )


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.itron.manifest``."""
    return Result.ok(ItronConnectorClient(ctx=ctx))


__all__ = ["ItronConnectorClient", "build_client"]
