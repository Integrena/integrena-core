"""Open-Closed outbound HES connector registry."""

from __future__ import annotations

from collections.abc import Sequence

from integrena_canonical import DomainError, HesVendor, Result
from integrena_connectors.ports.outbound import HesConnectorPort


class HesConnectorRegistry:
    """Extensible registry mapping HES vendor keys to concrete HesConnectorPort adapters."""

    def __init__(self, connectors: Sequence[HesConnectorPort] = ()) -> None:
        self._connectors: dict[str, HesConnectorPort] = {}
        for connector in connectors:
            reg_res = self.register(connector)
            if reg_res.is_err:
                raise ValueError(reg_res.unwrap_err().message)

    @staticmethod
    def _normalize_key(vendor: HesVendor | str) -> str:
        raw = vendor.value if isinstance(vendor, HesVendor) else vendor
        return raw.strip().lower()

    def register(self, connector: HesConnectorPort) -> Result[None, DomainError]:
        key = self._normalize_key(connector.vendor_key)
        if not key:
            return Result.fail(
                DomainError(
                    code="INVALID_VENDOR_KEY",
                    message="HES connector vendor_key must be non-empty.",
                    remediation_hint="Return a non-blank vendor_key from HesConnectorPort.",
                )
            )
        if key in self._connectors:
            return Result.fail(
                DomainError(
                    code="DUPLICATE_VENDOR_KEY",
                    message=f"HES connector '{key}' is already registered.",
                    remediation_hint="Use register_or_replace() to intentionally override an adapter.",
                )
            )
        self._connectors[key] = connector
        return Result.ok(None)

    def register_or_replace(self, connector: HesConnectorPort) -> Result[None, DomainError]:
        key = self._normalize_key(connector.vendor_key)
        if not key:
            return Result.fail(
                DomainError(
                    code="INVALID_VENDOR_KEY",
                    message="HES connector vendor_key must be non-empty.",
                    remediation_hint="Return a non-blank vendor_key from HesConnectorPort.",
                )
            )
        self._connectors[key] = connector
        return Result.ok(None)

    def resolve(self, vendor: HesVendor | str) -> Result[HesConnectorPort, DomainError]:
        key = self._normalize_key(vendor)
        connector = self._connectors.get(key)
        if connector is None:
            return Result.fail(
                DomainError(
                    code="UNSUPPORTED_HES_VENDOR",
                    message=f"No outbound HES connector registered for '{key}'.",
                    remediation_hint="Register the vendor connector in HesConnectorRegistry at startup.",
                )
            )
        return Result.ok(connector)

    @property
    def registered_vendors(self) -> tuple[str, ...]:
        return tuple(sorted(self._connectors.keys()))
