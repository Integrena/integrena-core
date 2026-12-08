"""Hardened outbound connector transports (HTTP REST/OAuth2/mTLS, SOAP WS-Security, Claim-Check, SFTP)."""

from connectors.ports.outbound import (
    HttpClientPort,
    HttpResponseSnapshot,
    SftpTransferError,
    SoapClientPort,
    SoapElement,
    SoapFault,
    SoapResponse,
    SoapVersion,
)
from connectors.transports.claim_check import (
    DEFAULT_CLAIM_CHECK_THRESHOLD_BYTES,
    ClaimCheckRouter,
)
from connectors.transports.http_circuit_breaker import (
    CircuitBreakerConfig,
    CircuitPermit,
    CircuitState,
    EndpointCircuitBreaker,
)
from connectors.transports.http_oauth2 import (
    DEFAULT_MAX_OAUTH2_RESPONSE_BYTES,
    OAuth2ClientCredentialsConfig,
    OAuth2SingleFlightTokenManager,
)
from connectors.transports.http_rest import ResilientHttpClient
from connectors.transports.http_retry import (
    DEFAULT_TRANSIENT_STATUS_CODES,
    IDEMPOTENT_HTTP_METHODS,
    HttpRetryPolicy,
    parse_retry_after_seconds,
)
from connectors.transports.http_ssrf import (
    DEFAULT_MAX_RESPONSE_BYTES,
    SsrfPinnedAsyncNetworkBackend,
)
from connectors.transports.http_tls import (
    MtlsConfig,
    build_mtls_ssl_context,
)
from connectors.transports.response_parsing import (
    RETRYABLE_TRANSPORT_ERROR_CODES,
    build_http_status_failure,
    encode_inline_utf8_or_base64,
    encode_inline_xml_safe_or_base64,
    extract_ack_id,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
    validate_endpoint_url_format,
    validate_reserved_headers,
)
from connectors.transports.sftp_outbound import (
    SftpDeliveryPolicy,
    SftpOutboundClient,
)
from connectors.transports.soap_mtls import (
    DEFAULT_MAX_SOAP_RESPONSE_BYTES,
    SoapMtlsClient,
    WsSecurityPasswordMode,
    WsSecurityUsernameToken,
    build_soap_envelope_bytes,
    inspect_soap_vendor_body,
    parse_soap_response_bytes,
    safe_xml_parser,
)

__all__ = [
    "DEFAULT_CLAIM_CHECK_THRESHOLD_BYTES",
    "DEFAULT_MAX_OAUTH2_RESPONSE_BYTES",
    "DEFAULT_MAX_RESPONSE_BYTES",
    "DEFAULT_MAX_SOAP_RESPONSE_BYTES",
    "DEFAULT_TRANSIENT_STATUS_CODES",
    "IDEMPOTENT_HTTP_METHODS",
    "RETRYABLE_TRANSPORT_ERROR_CODES",
    "CircuitBreakerConfig",
    "CircuitPermit",
    "CircuitState",
    "ClaimCheckRouter",
    "EndpointCircuitBreaker",
    "HttpClientPort",
    "HttpResponseSnapshot",
    "HttpRetryPolicy",
    "MtlsConfig",
    "OAuth2ClientCredentialsConfig",
    "OAuth2SingleFlightTokenManager",
    "ResilientHttpClient",
    "SftpDeliveryPolicy",
    "SftpOutboundClient",
    "SftpTransferError",
    "SoapClientPort",
    "SoapElement",
    "SoapFault",
    "SoapMtlsClient",
    "SoapResponse",
    "SoapVersion",
    "SsrfPinnedAsyncNetworkBackend",
    "WsSecurityPasswordMode",
    "WsSecurityUsernameToken",
    "build_http_status_failure",
    "build_mtls_ssl_context",
    "build_soap_envelope_bytes",
    "encode_inline_utf8_or_base64",
    "encode_inline_xml_safe_or_base64",
    "extract_ack_id",
    "inspect_soap_vendor_body",
    "is_retryable_transport_error",
    "is_success_http_status",
    "parse_retry_after_seconds",
    "parse_soap_response_bytes",
    "safe_xml_parser",
    "try_parse_json_dict",
    "validate_endpoint_url_format",
    "validate_reserved_headers",
]
