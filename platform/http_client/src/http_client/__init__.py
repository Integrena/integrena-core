"""Platform HTTP/SOAP Client capability (IP-pinned SSRF, mTLS, OAuth2, retry, circuit breaker, SOAP).

SOAP helpers are loaded lazily via PEP 562 ``__getattr__`` so lightweight REST-only
callers (such as ``apps/api``) do not eagerly import ``lxml``.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

from http_client.circuit_breaker import (
    CircuitBreakerConfig,
    CircuitPermit,
    CircuitState,
    EndpointCircuitBreaker,
)
from http_client.error_classifier import (
    DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS,
    DEFAULT_RATE_LIMIT_FALLBACK_SECONDS,
    ConflictStrategy,
    HttpAuthExpiredError,
    HttpAuthForbiddenError,
    HttpConflictError,
    HttpFailureClassification,
    HttpRateLimitedError,
    HttpTransientError,
    HttpUpstreamError,
    HttpValidationError,
    InvalidResponsePayloadError,
    OutboundFailureCategory,
    build_http_domain_error,
    classify_http_status,
    to_domain_error,
)
from http_client.oauth2 import (
    DEFAULT_MAX_OAUTH2_RESPONSE_BYTES,
    DEFAULT_PROACTIVE_REFRESH_BUFFER_SECONDS,
    DistributedOAuth2Config,
    DistributedOAuth2TokenManager,
    OAuth2ClientCredentialsConfig,
    OAuth2GrantType,
    OAuth2SingleFlightTokenManager,
    OAuth2TokenManagerPort,
    OAuth2TokenRecord,
    OAuth2TokenStorePort,
    parse_oauth2_secret_config,
)
from http_client.ports import (
    HttpClientPort,
    HttpResponseSnapshot,
    HttpTransportFailure,
    SoapClientPort,
    SoapElement,
    SoapFault,
    SoapResponse,
    SoapVersion,
)
from http_client.response_parsing import (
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
from http_client.rest import ResilientHttpClient
from http_client.retry import (
    DEFAULT_TRANSIENT_STATUS_CODES,
    IDEMPOTENT_HTTP_METHODS,
    HttpRetryPolicy,
    parse_rate_limit_headers,
    parse_retry_after_seconds,
)
from http_client.tls import (
    MtlsConfig,
    build_default_tls_context,
    build_mtls_ssl_context,
    resolve_mtls_config_from_dir,
)
from security.http_ssrf import (
    DEFAULT_MAX_RESPONSE_BYTES,
    SsrfPinnedAsyncNetworkBackend,
)

if TYPE_CHECKING:
    from http_client.soap import (
        DEFAULT_MAX_SOAP_RESPONSE_BYTES,
        SoapMtlsClient,
        WsSecurityPasswordMode,
        WsSecurityUsernameToken,
        build_soap_envelope_bytes,
        inspect_soap_vendor_body,
        parse_soap_response_bytes,
        safe_xml_parser,
    )
else:
    _SOAP_EXPORTS: frozenset[str] = frozenset(
        {
            "DEFAULT_MAX_SOAP_RESPONSE_BYTES",
            "SoapMtlsClient",
            "WsSecurityPasswordMode",
            "WsSecurityUsernameToken",
            "build_soap_envelope_bytes",
            "inspect_soap_vendor_body",
            "parse_soap_response_bytes",
            "safe_xml_parser",
        }
    )

    def __getattr__(name: str) -> object:
        if name in _SOAP_EXPORTS:
            soap_mod = importlib.import_module("http_client.soap")
            value = vars(soap_mod)[name]
            globals()[name] = value
            return value
        raise AttributeError(f"module 'http_client' has no attribute {name!r}")

    def __dir__() -> list[str]:
        return sorted(set(globals()) | set(__all__))


__all__ = [
    "DEFAULT_MAX_OAUTH2_RESPONSE_BYTES",
    "DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS",
    "DEFAULT_MAX_RESPONSE_BYTES",
    "DEFAULT_MAX_SOAP_RESPONSE_BYTES",
    "DEFAULT_PROACTIVE_REFRESH_BUFFER_SECONDS",
    "DEFAULT_RATE_LIMIT_FALLBACK_SECONDS",
    "DEFAULT_TRANSIENT_STATUS_CODES",
    "IDEMPOTENT_HTTP_METHODS",
    "CircuitBreakerConfig",
    "CircuitPermit",
    "CircuitState",
    "ConflictStrategy",
    "DistributedOAuth2Config",
    "DistributedOAuth2TokenManager",
    "EndpointCircuitBreaker",
    "HttpAuthExpiredError",
    "HttpAuthForbiddenError",
    "HttpClientPort",
    "HttpConflictError",
    "HttpFailureClassification",
    "HttpRateLimitedError",
    "HttpResponseSnapshot",
    "HttpRetryPolicy",
    "HttpTransientError",
    "HttpTransportFailure",
    "HttpUpstreamError",
    "HttpValidationError",
    "InvalidResponsePayloadError",
    "MtlsConfig",
    "OAuth2ClientCredentialsConfig",
    "OAuth2GrantType",
    "OAuth2SingleFlightTokenManager",
    "OAuth2TokenManagerPort",
    "OAuth2TokenRecord",
    "OAuth2TokenStorePort",
    "OutboundFailureCategory",
    "ResilientHttpClient",
    "SoapClientPort",
    "SoapElement",
    "SoapFault",
    "SoapMtlsClient",
    "SoapResponse",
    "SoapVersion",
    "SsrfPinnedAsyncNetworkBackend",
    "WsSecurityPasswordMode",
    "WsSecurityUsernameToken",
    "build_default_tls_context",
    "build_http_domain_error",
    "build_http_status_failure",
    "build_mtls_ssl_context",
    "build_soap_envelope_bytes",
    "classify_http_status",
    "encode_inline_utf8_or_base64",
    "encode_inline_xml_safe_or_base64",
    "extract_ack_id",
    "inspect_soap_vendor_body",
    "is_retryable_transport_error",
    "is_success_http_status",
    "parse_oauth2_secret_config",
    "parse_rate_limit_headers",
    "parse_retry_after_seconds",
    "parse_soap_response_bytes",
    "resolve_mtls_config_from_dir",
    "safe_xml_parser",
    "to_domain_error",
    "try_parse_json_dict",
    "validate_endpoint_url_format",
    "validate_reserved_headers",
]
