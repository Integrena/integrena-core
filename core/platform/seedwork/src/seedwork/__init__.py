"""Pure domain-agnostic DDD seedwork package."""

from seedwork.aggregate import AggregateRoot
from seedwork.callables import CallableRef, resolve_callable_ref
from seedwork.errors import (
    AuthenticationError,
    AuthorizationError,
    ConflictError,
    DomainError,
    DomainErrorProtocol,
    ErrorCategory,
    InternalError,
    NotFoundError,
    PayloadTooLargeError,
    RateLimitedError,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)
from seedwork.events import DOMAIN_EVENT_ID_PREFIX, DomainEvent
from seedwork.ids import generate_id
from seedwork.result import Result
from seedwork.types import (
    UNSET,
    JsonDict,
    JsonPrimitive,
    JsonValue,
    ReadOnlyJsonValue,
    UnsetType,
    freeze_json_mapping,
    freeze_json_value,
    resolve_unset,
    unfreeze_json_mapping,
    unfreeze_json_value,
)
from seedwork.validation import (
    is_valid_sha256,
    normalize_optional_utc,
    require_aware_utc,
    validate_http_status_code,
)

__all__ = [
    "DOMAIN_EVENT_ID_PREFIX",
    "UNSET",
    "AggregateRoot",
    "AuthenticationError",
    "AuthorizationError",
    "CallableRef",
    "ConflictError",
    "DomainError",
    "DomainErrorProtocol",
    "DomainEvent",
    "ErrorCategory",
    "InternalError",
    "JsonDict",
    "JsonPrimitive",
    "JsonValue",
    "NotFoundError",
    "PayloadTooLargeError",
    "RateLimitedError",
    "ReadOnlyJsonValue",
    "Result",
    "TransientError",
    "UnsetType",
    "UpstreamFailureError",
    "ValidationError",
    "freeze_json_mapping",
    "freeze_json_value",
    "generate_id",
    "is_valid_sha256",
    "normalize_optional_utc",
    "require_aware_utc",
    "resolve_callable_ref",
    "resolve_unset",
    "unfreeze_json_mapping",
    "unfreeze_json_value",
    "validate_http_status_code",
]
