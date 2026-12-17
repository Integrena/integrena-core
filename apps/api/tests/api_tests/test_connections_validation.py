"""Focused SRP unit tests for Connections mTLS symlink jail, probe strategies, and checkpoint validation."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import cast

import pytest

from api.application.connections import (
    ProbeOutcome,
    ProbeRuntimeContext,
    ResetEntityCheckpointCommand,
    ResetEntityCheckpointUseCase,
    TestConnectionUseCase,
)
from api.application.connections._validation import validate_cert_root_containment
from api.ports import AuthenticatedOperator, PlatformOpsStorePort
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionTestStatus,
    PlatformConnectionCategory,
    SyncMode,
)
from seedwork import DomainError, Result

from ._fakes import InMemoryPlatformOpsStore


def _admin_operator() -> AuthenticatedOperator:
    return AuthenticatedOperator(
        subject="usr_conn_admin",
        org_unit_id="opco_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("admin",),
        ),
        client_ip="127.0.0.1",
        roles=("admin",),
    )


@pytest.mark.unit
def test_validate_cert_root_containment_rejects_cyclic_symlink(tmp_path: Path) -> None:
    link_a = tmp_path / "loop_a.pem"
    link_b = tmp_path / "loop_b.pem"
    link_a.symlink_to(link_b)
    link_b.symlink_to(link_a)

    res = validate_cert_root_containment("loop_a.pem", allowed_cert_root=tmp_path)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_MTLS_CERT_PATH"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_dispatches_injected_protocol_strategy() -> None:
    now = datetime(2026, 6, 1, tzinfo=UTC)
    conn = ConnectionSpec.create(
        slug="custom-rest",
        name="Custom REST",
        category=PlatformConnectionCategory.GENERIC,
        vendor="generic",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://api.example.com",
        auth_type=ConnectionAuthType.NONE,
        now_utc=now,
    ).unwrap()

    class _RecordingProbeStrategy:
        def __init__(self) -> None:
            self.probed_ids: list[str] = []

        async def probe(self, spec: ConnectionSpec, ctx: ProbeRuntimeContext) -> ProbeOutcome:
            _ = ctx
            self.probed_ids.append(spec.id)
            return ProbeOutcome(
                status=ConnectionTestStatus.HEALTHY,
                detail="Custom injected strategy verified endpoint.",
            )

    class _SingleConnRepo:
        def __init__(self) -> None:
            self.saved = conn

        async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
            return self.saved if connection_id == self.saved.id else None

        async def save_connection(
            self, spec: ConnectionSpec
        ) -> Result[ConnectionSpec, DomainError]:
            self.saved = spec
            return Result.ok(spec)

    strategy = _RecordingProbeStrategy()
    repo = _SingleConnRepo()
    res = await TestConnectionUseCase(
        connection_repo=cast("ConnectionRepositoryPort", repo),
        discovery_connector=None,
        probe_strategies=MappingProxyType({ConnectionProtocol.REST: strategy}),
        clock=lambda: now,
    ).execute(conn.id)

    assert res.is_ok
    assert strategy.probed_ids == [conn.id]
    assert res.unwrap().detail == "Custom injected strategy verified endpoint."


@pytest.mark.unit
@pytest.mark.asyncio
async def test_reset_checkpoint_rejects_short_audit_reason() -> None:
    now = datetime(2026, 6, 1, tzinfo=UTC)
    entity = ConnectionEntityConfig.create(
        connection_id="ig_con_1",
        source_entity_name="meters",
        canonical_entity_type="METER_ASSET",
        is_enabled=True,
        sync_mode=SyncMode.MANUAL,
        now_utc=now,
    ).unwrap()

    class _EntityRepo:
        async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
            return entity if entity_id == entity.id else None

    res = await ResetEntityCheckpointUseCase(
        connection_repo=cast("ConnectionRepositoryPort", _EntityRepo()),
        ops_store=cast("PlatformOpsStorePort", InMemoryPlatformOpsStore()),
        clock=lambda: now,
    ).execute(
        ResetEntityCheckpointCommand(
            connection_id="ig_con_1",
            entity_id=entity.id,
            reason="fix",
        ),
        operator=_admin_operator(),
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_OPERATOR_REASON"
