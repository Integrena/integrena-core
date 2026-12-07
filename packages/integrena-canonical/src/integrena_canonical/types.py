"""Strict JSON types and UNSET sentinel for pure Integrena domain contracts."""

from __future__ import annotations

type JsonPrimitive = str | int | float | bool | None
type JsonValue = JsonPrimitive | dict[str, JsonValue] | list[JsonValue]
type JsonDict = dict[str, JsonValue]


class UnsetType:
    """Singleton sentinel distinguishing omitted optional patch fields from explicit None."""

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
