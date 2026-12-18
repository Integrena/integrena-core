"""Open-Closed outbound MDM egress and ERP/FSM connector registries."""

from __future__ import annotations

from collections.abc import Sequence

from energy.entities.models import TargetSystem
from energy.workflows.gateways.ports._registry import KeyedAdapterRegistry
from energy.workflows.gateways.ports.outbound import (
    ErpConnectorPort,
    MdmEgressPort,
)
from seedwork import DomainError, Result


class MdmEgressRegistry:
    """Extensible registry mapping MDM target_system keys to concrete MdmEgressPort adapters."""

    def __init__(self, adapters: Sequence[MdmEgressPort] = ()) -> None:
        self._inner = KeyedAdapterRegistry[MdmEgressPort](
            adapters=adapters,
            key_fn=lambda a: a.target_system,
            entity_label="MDM egress adapter",
            key_attr_name="target_system",
            registry_name="MdmEgressRegistry",
            invalid_key_code="INVALID_MDM_SYSTEM_KEY",
            duplicate_key_code="DUPLICATE_MDM_SYSTEM_KEY",
            unsupported_key_code="UNSUPPORTED_MDM_SYSTEM",
        )

    def register(self, adapter: MdmEgressPort) -> Result[None, DomainError]:
        return self._inner.register(adapter)

    def register_or_replace(self, adapter: MdmEgressPort) -> Result[None, DomainError]:
        return self._inner.register_or_replace(adapter)

    def resolve(self, target_system: TargetSystem | str) -> Result[MdmEgressPort, DomainError]:
        return self._inner.resolve(target_system)

    @property
    def registered_systems(self) -> tuple[str, ...]:
        return self._inner.registered_keys


class ErpConnectorRegistry:
    """Extensible registry mapping ERP/CIS/FSM target_system keys to ErpConnectorPort adapters."""

    def __init__(self, connectors: Sequence[ErpConnectorPort] = ()) -> None:
        self._inner = KeyedAdapterRegistry[ErpConnectorPort](
            adapters=connectors,
            key_fn=lambda c: c.target_system,
            entity_label="ERP connector",
            key_attr_name="target_system",
            registry_name="ErpConnectorRegistry",
            invalid_key_code="INVALID_ERP_SYSTEM_KEY",
            duplicate_key_code="DUPLICATE_ERP_SYSTEM_KEY",
            unsupported_key_code="UNSUPPORTED_TARGET_SYSTEM",
        )

    def register(self, connector: ErpConnectorPort) -> Result[None, DomainError]:
        return self._inner.register(connector)

    def register_or_replace(self, connector: ErpConnectorPort) -> Result[None, DomainError]:
        return self._inner.register_or_replace(connector)

    def resolve(self, target_system: TargetSystem | str) -> Result[ErpConnectorPort, DomainError]:
        return self._inner.resolve(target_system)

    @property
    def registered_systems(self) -> tuple[str, ...]:
        return self._inner.registered_keys
