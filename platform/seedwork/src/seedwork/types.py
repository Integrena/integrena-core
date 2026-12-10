"""Strict JSON types and UNSET sentinel for pure platform and domain contracts."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import ClassVar

type JsonPrimitive = str | int | float | bool | None
type JsonValue = JsonPrimitive | dict[str, JsonValue] | list[JsonValue]
type JsonDict = dict[str, JsonValue]
type ReadOnlyJsonValue = (
    JsonPrimitive | Mapping[str, ReadOnlyJsonValue] | Sequence[ReadOnlyJsonValue]
)


def freeze_json_value(value: ReadOnlyJsonValue) -> ReadOnlyJsonValue:
    """Recursively freeze nested JSON mappings and sequences into immutable containers."""
    if isinstance(value, Mapping):
        return MappingProxyType({str(k): freeze_json_value(v) for k, v in value.items()})
    if isinstance(value, str):
        return value
    if isinstance(value, Sequence):
        return tuple(freeze_json_value(item) for item in value)
    return value


def freeze_json_mapping(
    mapping: Mapping[str, ReadOnlyJsonValue],
) -> Mapping[str, ReadOnlyJsonValue]:
    """Return a deeply immutable MappingProxyType snapshot of a JSON-compatible mapping."""
    return MappingProxyType({str(k): freeze_json_value(v) for k, v in mapping.items()})


def unfreeze_json_value(value: ReadOnlyJsonValue) -> JsonValue:
    """Recursively materialize a frozen JSON structure into plain dict/list for serialization."""
    if isinstance(value, Mapping):
        return {str(k): unfreeze_json_value(v) for k, v in value.items()}
    if isinstance(value, str):
        return value
    if isinstance(value, Sequence):
        return [unfreeze_json_value(item) for item in value]
    return value


def unfreeze_json_mapping(mapping: Mapping[str, ReadOnlyJsonValue]) -> JsonDict:
    """Materialize a deeply frozen JSON mapping into a mutable JsonDict for ORM/JSONB writes."""
    return {str(k): unfreeze_json_value(v) for k, v in mapping.items()}


class UnsetType:
    """Singleton sentinel distinguishing omitted optional patch fields from explicit None."""

    _instance: ClassVar[UnsetType | None] = None

    def __new__(cls) -> UnsetType:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "UNSET"

    def __bool__(self) -> bool:
        return False


UNSET: UnsetType = UnsetType()


def resolve_unset[T](candidate: T | UnsetType, current: T) -> T:
    """Return ``current`` when ``candidate`` is ``UNSET``, otherwise ``candidate``."""
    if isinstance(candidate, UnsetType):
        return current
    return candidate
