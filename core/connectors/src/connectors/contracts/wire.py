"""Pure domain-agnostic wire DTOs exchanged across ConnectorClientPort and WirePayloadParserPort."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType

from seedwork import JsonDict


@dataclass(frozen=True)
class WireEntityPage:
    """Single paginated batch of raw source records returned by a connector client."""

    entity_name: str
    records: tuple[JsonDict, ...]
    next_cursor: str | None = None
    has_more: bool = False


@dataclass(frozen=True)
class WireOperationRequest:
    """Generic idempotent outbound vendor operation (REST action, SOAP op, OData upsert, publish)."""

    operation_name: str
    idempotency_key: str
    source_ref_type: str
    source_ref_id: str
    correlation_id: str
    record_count: int
    payload: JsonDict
    endpoint_path: str | None = None
    extra_headers: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))

    def __post_init__(self) -> None:
        if not self.operation_name.strip():
            raise ValueError("WireOperationRequest.operation_name must be non-empty.")
        if not self.idempotency_key.strip():
            raise ValueError("WireOperationRequest.idempotency_key must be non-empty.")
        if not self.source_ref_type.strip():
            raise ValueError("WireOperationRequest.source_ref_type must be non-empty.")
        if not self.source_ref_id.strip():
            raise ValueError("WireOperationRequest.source_ref_id must be non-empty.")
        if isinstance(self.record_count, bool) or self.record_count < 0:
            raise ValueError("WireOperationRequest.record_count must be non-negative.")
        if not isinstance(self.extra_headers, MappingProxyType):
            object.__setattr__(self, "extra_headers", MappingProxyType(dict(self.extra_headers)))


@dataclass(frozen=True)
class WireBatchDispatchRequest:
    """Generic idempotent outbound bulk payload delivery (inline or Claim-Check)."""

    batch_id: str
    idempotency_key: str
    source_ref_type: str
    source_ref_id: str
    correlation_id: str
    record_count: int
    payload_bytes: bytes
    payload_sha256: str
    format_name: str = "json"
    extra_headers: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    metadata: JsonDict = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.batch_id.strip():
            raise ValueError("WireBatchDispatchRequest.batch_id must be non-empty.")
        if not self.idempotency_key.strip():
            raise ValueError("WireBatchDispatchRequest.idempotency_key must be non-empty.")
        if not self.source_ref_type.strip():
            raise ValueError("WireBatchDispatchRequest.source_ref_type must be non-empty.")
        if not self.source_ref_id.strip():
            raise ValueError("WireBatchDispatchRequest.source_ref_id must be non-empty.")
        if isinstance(self.record_count, bool) or self.record_count < 0:
            raise ValueError("WireBatchDispatchRequest.record_count must be non-negative.")
        if not isinstance(self.extra_headers, MappingProxyType):
            object.__setattr__(self, "extra_headers", MappingProxyType(dict(self.extra_headers)))


@dataclass(frozen=True)
class WireOperationReceipt:
    """Structured receipt returned by any outbound connector client operation."""

    vendor: str
    external_id: str
    accepted_at_utc: datetime
    http_status_code: int
    delivery_ledger_id: str | None = None
    response_payload: JsonDict = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class WireParsedRecord:
    """Single domain-agnostic parsed wire record yielded by a streaming connector parser."""

    record_index: int
    fields: JsonDict
    byte_offset: int = 0
    byte_length: int = 0


__all__ = [
    "WireBatchDispatchRequest",
    "WireEntityPage",
    "WireOperationReceipt",
    "WireOperationRequest",
    "WireParsedRecord",
]
