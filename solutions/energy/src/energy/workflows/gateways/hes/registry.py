"""Open-Closed outbound HES connector registry."""

from __future__ import annotations

from collections.abc import Sequence

from energy.entities.models import HesVendor
from energy.workflows.gateways.ports._registry import KeyedAdapterRegistry
from energy.workflows.gateways.ports.outbound import HesConnectorPort
from seedwork import DomainError, Result


class HesConnectorRegistry:
    """Extensible registry mapping HES vendor keys to concrete HesConnectorPort adapters."""

    def __init__(self, connectors: Sequence[HesConnectorPort] = ()) -> None:
        self._inner = KeyedAdapterRegistry[HesConnectorPort](
            adapters=connectors,
            key_fn=lambda c: c.vendor_key,
            entity_label="HES connector",
            key_attr_name="vendor_key",
            registry_name="HesConnectorRegistry",
            invalid_key_code="INVALID_VENDOR_KEY",
            duplicate_key_code="DUPLICATE_VENDOR_KEY",
            unsupported_key_code="UNSUPPORTED_HES_VENDOR",
        )

    def register(self, connector: HesConnectorPort) -> Result[None, DomainError]:
        return self._inner.register(connector)

    def register_or_replace(self, connector: HesConnectorPort) -> Result[None, DomainError]:
        return self._inner.register_or_replace(connector)

    def resolve(self, vendor: HesVendor | str) -> Result[HesConnectorPort, DomainError]:
        return self._inner.resolve(vendor)

    @property
    def registered_vendors(self) -> tuple[str, ...]:
        return self._inner.registered_keys
