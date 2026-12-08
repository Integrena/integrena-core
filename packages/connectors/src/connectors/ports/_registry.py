"""Strictly typed generic keyed adapter registry shared by HES, MDM, and ERP registries."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from enum import StrEnum

from canonical import DomainError, Result


class KeyedAdapterRegistry[TAdapter]:
    """Reusable Open-Closed registry mapping normalized string/StrEnum keys to adapter ports."""

    def __init__(
        self,
        *,
        adapters: Sequence[TAdapter],
        key_fn: Callable[[TAdapter], str],
        entity_label: str,
        key_attr_name: str,
        registry_name: str,
        invalid_key_code: str,
        duplicate_key_code: str,
        unsupported_key_code: str,
    ) -> None:
        self._adapters: dict[str, TAdapter] = {}
        self._key_fn = key_fn
        self._entity_label = entity_label
        self._key_attr_name = key_attr_name
        self._registry_name = registry_name
        self._invalid_key_code = invalid_key_code
        self._duplicate_key_code = duplicate_key_code
        self._unsupported_key_code = unsupported_key_code
        for adapter in adapters:
            reg_res = self.register(adapter)
            if reg_res.is_err:
                raise ValueError(reg_res.unwrap_err().message)

    @staticmethod
    def normalize_key(key: StrEnum | str) -> str:
        raw = key.value if isinstance(key, StrEnum) else key
        return raw.strip().lower()

    def _invalid_key_error(self) -> DomainError:
        return DomainError(
            code=self._invalid_key_code,
            message=f"{self._entity_label} {self._key_attr_name} must be non-empty.",
            remediation_hint=f"Return a non-blank {self._key_attr_name} from {self._entity_label}.",
            retryable=False,
        )

    def register(self, adapter: TAdapter) -> Result[None, DomainError]:
        key = self.normalize_key(self._key_fn(adapter))
        if not key:
            return Result.fail(self._invalid_key_error())
        if key in self._adapters:
            return Result.fail(
                DomainError(
                    code=self._duplicate_key_code,
                    message=f"{self._entity_label} '{key}' is already registered.",
                    remediation_hint="Use register_or_replace() to intentionally override an adapter.",
                    retryable=False,
                )
            )
        self._adapters[key] = adapter
        return Result.ok(None)

    def register_or_replace(self, adapter: TAdapter) -> Result[None, DomainError]:
        key = self.normalize_key(self._key_fn(adapter))
        if not key:
            return Result.fail(self._invalid_key_error())
        self._adapters[key] = adapter
        return Result.ok(None)

    def resolve(self, key: StrEnum | str) -> Result[TAdapter, DomainError]:
        normalized = self.normalize_key(key)
        adapter = self._adapters.get(normalized)
        if adapter is None:
            return Result.fail(
                DomainError(
                    code=self._unsupported_key_code,
                    message=f"No outbound {self._entity_label} registered for '{normalized}'.",
                    remediation_hint=(
                        f"Register the {self._entity_label} in {self._registry_name} at startup."
                    ),
                    retryable=False,
                )
            )
        return Result.ok(adapter)

    @property
    def registered_keys(self) -> tuple[str, ...]:
        return tuple(sorted(self._adapters.keys()))
