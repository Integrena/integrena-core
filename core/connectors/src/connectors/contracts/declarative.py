"""Pure declarative HTTP manifest and UI property-schema value objects."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Literal

from seedwork import JsonDict, JsonValue

HttpMethod = Literal["GET", "POST", "PUT", "PATCH", "DELETE"]

_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2e|2f|5c)", re.IGNORECASE)

BLOCKED_DECLARATIVE_HEADERS: frozenset[str] = frozenset(
    {
        "host",
        "authorization",
        "proxy-authorization",
        "x-api-key",
        "x-correlation-id",
        "idempotency-key",
        "connection",
        "upgrade",
        "te",
        "trailer",
        "transfer-encoding",
        "content-length",
    }
)

MAX_DECLARATIVE_PAGE_SIZE = 10_000


class PaginationType(StrEnum):
    """Supported pagination protocols for declarative HTTP streams."""

    NONE = "NONE"
    CURSOR = "CURSOR"
    OFFSET = "OFFSET"
    PAGE = "PAGE"


class PropertyType(StrEnum):
    """UI form field types for declarative connector configuration schemas."""

    TEXT = "TEXT"
    SECRET_TEXT = "SECRET_TEXT"
    NUMBER = "NUMBER"
    BOOLEAN = "BOOLEAN"
    DROPDOWN = "DROPDOWN"
    URL = "URL"


@dataclass(frozen=True)
class DropdownOption:
    """Selectable choice for a dropdown connector property."""

    label: str
    value: str

    def __post_init__(self) -> None:
        if not self.label.strip():
            raise ValueError("DropdownOption.label must be non-empty.")
        if not self.value.strip():
            raise ValueError("DropdownOption.value must be non-empty.")

    def to_dict(self) -> JsonDict:
        return {"label": self.label, "value": self.value}


@dataclass(frozen=True)
class ConnectorProperty:
    """Individual configuration parameter exposed to connector setup UIs."""

    name: str
    label: str
    property_type: PropertyType
    required: bool = True
    default: str | int | float | bool | None = None
    description: str | None = None
    options: tuple[DropdownOption, ...] = ()

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("ConnectorProperty.name must be non-empty.")
        if not self.label.strip():
            raise ValueError("ConnectorProperty.label must be non-empty.")
        if self.property_type is PropertyType.DROPDOWN and not self.options:
            raise ValueError(f"Dropdown property '{self.name}' must declare at least one option.")

    def to_dict(self) -> JsonDict:
        payload: JsonDict = {
            "name": self.name,
            "label": self.label,
            "type": self.property_type.value,
            "required": self.required,
        }
        if self.default is not None:
            payload["default"] = self.default
        if self.description is not None:
            payload["description"] = self.description
        if self.options:
            opts: list[JsonValue] = [opt.to_dict() for opt in self.options]
            payload["options"] = opts
        return payload


@dataclass(frozen=True)
class ConnectorPropertySchema:
    """Declarative UI configuration schema owned by a connector manifest."""

    properties: tuple[ConnectorProperty, ...] = ()

    def __post_init__(self) -> None:
        seen: set[str] = set()
        for prop in self.properties:
            key = prop.name.strip().lower()
            if key in seen:
                raise ValueError(f"Duplicate connector property name '{prop.name}'.")
            seen.add(key)

    def to_dict(self) -> JsonDict:
        props: list[JsonValue] = [p.to_dict() for p in self.properties]
        return {"properties": props}


@dataclass(frozen=True)
class PaginationConfig:
    """Pagination parameters for a declarative HTTP stream."""

    pagination_type: PaginationType = PaginationType.NONE
    page_size: int = 100
    cursor_param: str = "cursor"
    limit_param: str = "limit"
    offset_param: str = "offset"
    page_param: str = "page"

    def __post_init__(self) -> None:
        if isinstance(self.page_size, bool) or self.page_size <= 0:
            raise ValueError("PaginationConfig.page_size must be a positive integer.")
        if self.page_size > MAX_DECLARATIVE_PAGE_SIZE:
            raise ValueError(
                f"PaginationConfig.page_size exceeds maximum {MAX_DECLARATIVE_PAGE_SIZE}."
            )
        for field_name, val in (
            ("cursor_param", self.cursor_param),
            ("limit_param", self.limit_param),
            ("offset_param", self.offset_param),
            ("page_param", self.page_param),
        ):
            if not val.strip():
                raise ValueError(f"PaginationConfig.{field_name} must be non-empty.")


@dataclass(frozen=True)
class HttpActionSpec:
    """Declarative HTTP endpoint specification for health checks, reads, and writes."""

    path: str
    method: HttpMethod = "GET"
    headers: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    query_params: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    pagination: PaginationConfig = field(default_factory=PaginationConfig)
    response_records_path: str | None = None
    response_cursor_path: str | None = None

    def __post_init__(self) -> None:
        clean_path = self.path.strip()
        if not clean_path or not clean_path.startswith("/"):
            raise ValueError(
                "HttpActionSpec.path must be a non-empty relative path starting with '/'."
            )
        if (
            clean_path.startswith("//")
            or "://" in clean_path
            or "\\" in clean_path
            or "?" in clean_path
            or "#" in clean_path
            or ".." in clean_path.split("/")
            or _CONTROL_CHAR_RE.search(clean_path) is not None
            or _ENCODED_TRAVERSAL_RE.search(clean_path) is not None
        ):
            raise ValueError(
                f"HttpActionSpec.path '{clean_path}' contains forbidden URL, control, or traversal tokens."
            )
        clean_headers: dict[str, str] = {}
        seen_header_lows: set[str] = set()
        for k, v in self.headers.items():
            if _CONTROL_CHAR_RE.search(k) is not None or _CONTROL_CHAR_RE.search(v) is not None:
                raise ValueError(
                    f"HttpActionSpec.headers['{k.strip()}'] contains forbidden control characters."
                )
            clean_k = k.strip()
            if not clean_k:
                raise ValueError("HttpActionSpec.headers must not contain empty keys.")
            low_k = clean_k.lower()
            if low_k in BLOCKED_DECLARATIVE_HEADERS:
                raise ValueError(
                    f"Header '{clean_k}' is blocked from declarative HTTP specs for security."
                )
            if low_k in seen_header_lows:
                raise ValueError(
                    f"Duplicate case-insensitive header '{clean_k}' in HttpActionSpec.headers."
                )
            seen_header_lows.add(low_k)
            clean_headers[clean_k] = v
        clean_params: dict[str, str] = {}
        for pk, pv in self.query_params.items():
            clean_pk = pk.strip()
            if not clean_pk:
                raise ValueError("HttpActionSpec.query_params must not contain empty keys.")
            if (
                _CONTROL_CHAR_RE.search(clean_pk) is not None
                or _CONTROL_CHAR_RE.search(pv) is not None
            ):
                raise ValueError(
                    f"HttpActionSpec.query_params['{clean_pk}'] contains forbidden control characters."
                )
            clean_params[clean_pk] = pv
        object.__setattr__(self, "path", clean_path)
        object.__setattr__(self, "headers", MappingProxyType(clean_headers))
        object.__setattr__(self, "query_params", MappingProxyType(clean_params))


@dataclass(frozen=True)
class DeclarativeHttpSpec:
    """Self-contained HTTP action map enabling manifest-only REST connectors."""

    check_action: HttpActionSpec | None = None
    streams: Mapping[str, HttpActionSpec] = field(default_factory=lambda: MappingProxyType({}))
    write_actions: Mapping[str, HttpActionSpec] = field(
        default_factory=lambda: MappingProxyType({})
    )
    default_entity_path_template: str | None = "/discovery/entities/{entity_name}"

    def __post_init__(self) -> None:
        if self.default_entity_path_template is not None:
            tmpl = self.default_entity_path_template.strip()
            if not tmpl or not tmpl.startswith("/") or "{entity_name}" not in tmpl:
                raise ValueError(
                    "DeclarativeHttpSpec.default_entity_path_template must start with '/' "
                    "and contain '{entity_name}'."
                )
            if (
                tmpl.startswith("//")
                or "://" in tmpl
                or "\\" in tmpl
                or "?" in tmpl
                or "#" in tmpl
                or ".." in tmpl.split("/")
                or _CONTROL_CHAR_RE.search(tmpl) is not None
                or _ENCODED_TRAVERSAL_RE.search(tmpl) is not None
            ):
                raise ValueError(
                    f"DeclarativeHttpSpec.default_entity_path_template '{tmpl}' is invalid."
                )
            object.__setattr__(self, "default_entity_path_template", tmpl)
        norm_streams: dict[str, HttpActionSpec] = {}
        for name, spec in self.streams.items():
            clean = name.strip()
            if not clean:
                raise ValueError("DeclarativeHttpSpec.streams keys must be non-empty.")
            norm_streams[clean] = spec
        norm_writes: dict[str, HttpActionSpec] = {}
        for name, spec in self.write_actions.items():
            clean = name.strip()
            if not clean:
                raise ValueError("DeclarativeHttpSpec.write_actions keys must be non-empty.")
            norm_writes[clean] = spec
        object.__setattr__(self, "streams", MappingProxyType(norm_streams))
        object.__setattr__(self, "write_actions", MappingProxyType(norm_writes))


__all__ = [
    "BLOCKED_DECLARATIVE_HEADERS",
    "MAX_DECLARATIVE_PAGE_SIZE",
    "ConnectorProperty",
    "ConnectorPropertySchema",
    "DeclarativeHttpSpec",
    "DropdownOption",
    "HttpActionSpec",
    "HttpMethod",
    "PaginationConfig",
    "PaginationType",
    "PropertyType",
]
