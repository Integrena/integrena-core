"""Unit tests for MdmEgressRegistry open-closed multi-MDM routing."""

from __future__ import annotations

import pytest

from delivery_ledger import (
    DeliveryLedgerIdPrefix,
    DeliveryReceipt,
    DeliveryTransport,
)
from energy.entities.models import TargetSystem
from energy.workflows.gateways.enterprise import MdmEgressRegistry
from energy.workflows.gateways.ports import BatchDeliveryMetadata
from seedwork import DomainError, Result, generate_id


class _StubMdmAdapter:
    def __init__(self, system: str) -> None:
        self._system = system

    @property
    def target_system(self) -> str:
        return self._system

    async def deliver_silver_batch(
        self,
        *,
        payload_bytes: bytes,
        idempotency_key: str,
        metadata: BatchDeliveryMetadata,
    ) -> Result[DeliveryReceipt, DomainError]:
        _ = (payload_bytes, metadata)
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id=generate_id(DeliveryLedgerIdPrefix.DELIVERY_LEDGER),
                idempotency_key=idempotency_key,
                target_system=self._system,
                transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
                external_ack_id="ack-1",
                http_status_code=200,
            )
        )


@pytest.mark.unit
def test_mdm_egress_registry_resolves_enum_string_keys() -> None:
    oracle = _StubMdmAdapter(TargetSystem.ORACLE_MDM.value)
    itron = _StubMdmAdapter(TargetSystem.ITRON_EE.value)
    registry = MdmEgressRegistry((oracle, itron))

    assert registry.registered_systems == ("itron_ee", "oracle_mdm")
    assert registry.resolve(TargetSystem.ORACLE_MDM).unwrap() is oracle
    assert registry.resolve("  ITRON_EE ").unwrap() is itron


@pytest.mark.unit
def test_mdm_egress_registry_rejects_blank_key() -> None:
    registry = MdmEgressRegistry()
    res = registry.register(_StubMdmAdapter("   "))
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_MDM_SYSTEM_KEY"
    assert res.unwrap_err().retryable is False

    rep = registry.register_or_replace(_StubMdmAdapter(""))
    assert rep.is_err
    assert rep.unwrap_err().code == "INVALID_MDM_SYSTEM_KEY"


@pytest.mark.unit
def test_mdm_egress_registry_rejects_duplicate_registration() -> None:
    oracle_a = _StubMdmAdapter("oracle_mdm")
    oracle_b = _StubMdmAdapter("ORACLE_MDM")
    registry = MdmEgressRegistry((oracle_a,))

    dup = registry.register(oracle_b)
    assert dup.is_err
    assert dup.unwrap_err().code == "DUPLICATE_MDM_SYSTEM_KEY"

    with pytest.raises(ValueError, match="already registered"):
        MdmEgressRegistry((oracle_a, oracle_b))


@pytest.mark.unit
def test_mdm_egress_registry_replaces_existing_adapter() -> None:
    oracle_v1 = _StubMdmAdapter("oracle_mdm")
    oracle_v2 = _StubMdmAdapter("oracle_mdm")
    registry = MdmEgressRegistry((oracle_v1,))

    rep = registry.register_or_replace(oracle_v2)
    assert rep.is_ok
    assert registry.resolve("oracle_mdm").unwrap() is oracle_v2


@pytest.mark.unit
def test_mdm_egress_registry_fails_closed_for_unknown_system() -> None:
    registry = MdmEgressRegistry((_StubMdmAdapter("oracle_mdm"),))
    missing = registry.resolve("sap_isu")
    assert missing.is_err
    err = missing.unwrap_err()
    assert err.code == "UNSUPPORTED_MDM_SYSTEM"
    assert err.retryable is False
    assert err.remediation_hint
