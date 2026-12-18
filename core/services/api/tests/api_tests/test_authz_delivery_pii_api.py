"""SRP API tests for M2M explicit deny authorization and fail-closed delivery PII visibility."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from audit import PlatformAuditAction
from authz import (
    ActorType,
    AuthzReasonCode,
    AuthzRequest,
    HybridLocalAuthorizationEngine,
    InMemoryAuthzDirectory,
    InMemoryGlobalAuthzCatalog,
    L1LruPrincipalCache,
    MembershipDTO,
    OrgUnitLevel,
    OrgUnitNodeDTO,
    PlatformCapability,
    PrincipalContext,
    PrincipalSnapshotDTO,
    ResourceContext,
    RoleAssignmentDTO,
    RoleDefinitionDTO,
    UserStatus,
)
from config import RuntimeSettings
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport

from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness
from ._ingress_test_fakes import build_stub_module_manifest


def _build_delivery_pii_client() -> tuple[
    TestClient, OidcTestHarness, InMemoryPlatformOpsStore, DeliveryLedgerEntry, DeliveryLedgerEntry
]:
    now = datetime(2026, 12, 15, 10, 0, 0, tzinfo=UTC)
    oidc = OidcTestHarness()
    ops_store = InMemoryPlatformOpsStore()
    service_order_dlv = DeliveryLedgerEntry(
        id="ig_dlv_so_pii_1",
        idempotency_key="sap:so:pii-1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type="SERVICE_ORDER",
        source_ref_id="SO-1",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="c" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
        correlation_id="corr-so-1",
        http_status_code=200,
        external_ack_id="sap-ack-1",
        request_payload_json={"customerName": "Jane Doe", "orderId": "SO-1"},
        response_payload_json={"status": "ACCEPTED"},
    )
    outage_dlv = DeliveryLedgerEntry(
        id="ig_dlv_out_tel_1",
        idempotency_key="oms:out:tel-1",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type="TELEMETRY_EVENT",
        source_ref_id="ig_mev_1",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="d" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
        correlation_id="corr-out-1",
        http_status_code=202,
        external_ack_id="oms-ack-1",
        request_payload_json={"outages": [{"outageId": "ig_mev_1"}]},
        response_payload_json={"ackId": "oms-ack-1"},
    )
    ops_store.deliveries[service_order_dlv.id] = service_order_dlv
    ops_store.deliveries[outage_dlv.id] = outage_dlv
    app = create_app(
        RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(authz_runtime=oidc.authz_runtime, platform_ops_store=ops_store),
        manifests=(
            build_stub_module_manifest(non_pii_delivery_ref_types=frozenset({"TELEMETRY_EVENT"})),
        ),
    )
    return TestClient(app), oidc, ops_store, service_order_dlv, outage_dlv


@pytest.mark.unit
async def test_m2m_service_account_honors_role_targeted_explicit_deny() -> None:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    directory = InMemoryAuthzDirectory(
        org_units=(
            OrgUnitNodeDTO(
                org_unit_id="opco_root",
                name="OpCo Root",
                level=OrgUnitLevel.OPERATING_COMPANY,
                hierarchy_path="opco_root",
            ),
        ),
        roles=(
            RoleDefinitionDTO(
                role_id="role_svc_restricted",
                name="Restricted Service Role",
                capabilities=frozenset(),
                deny_capabilities=frozenset({PlatformCapability.OPS_OPERATOR.value}),
            ),
        ),
        principals=(
            PrincipalSnapshotDTO(
                user_id="svc_scheduler",
                status=UserStatus.ACTIVE,
                memberships=(MembershipDTO(org_unit_id="opco_root"),),
                role_assignments=(
                    RoleAssignmentDTO(role_id="role_svc_restricted", org_unit_id="opco_root"),
                ),
            ),
        ),
    )
    engine = HybridLocalAuthorizationEngine(
        directory=directory,
        catalog=InMemoryGlobalAuthzCatalog(),
        cache=L1LruPrincipalCache(),
        clock=lambda: now,
    )
    decision = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(
                user_id="svc_scheduler",
                actor_type=ActorType.SERVICE_ACCOUNT,
                token_scopes=(PlatformCapability.OPS_OPERATOR.value,),
                bound_org_unit_id="opco_root",
            ),
            target_org_unit_id="opco_root",
            action=PlatformCapability.OPS_OPERATOR.value,
            resource=ResourceContext(resource_type="workflow", resource_id="wf-1"),
        )
    )
    assert decision.is_allowed is False
    assert decision.reason_code is AuthzReasonCode.DENIED_EXPLICIT_POLICY
    assert "role_svc_restricted" in decision.effective_role_ids


@pytest.mark.unit
def test_delivery_detail_returns_404_for_unknown_delivery() -> None:
    client, oidc, _ops_store, _so_dlv, _out_dlv = _build_delivery_pii_client()
    viewer_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}
    resp = client.get("/api/v1/deliveries/ig_dlv_missing", headers=viewer_headers)
    assert resp.status_code == 404


@pytest.mark.unit
def test_delivery_detail_redacts_non_telemetry_payload_without_pii_capability() -> None:
    client, oidc, _ops_store, service_order_dlv, _out_dlv = _build_delivery_pii_client()
    viewer_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}
    redacted = client.get(f"/api/v1/deliveries/{service_order_dlv.id}", headers=viewer_headers)
    assert redacted.status_code == 200
    assert redacted.json()["request_payload_json"] is None
    assert redacted.json()["response_payload_json"] is None


@pytest.mark.unit
def test_delivery_detail_records_pii_audit_for_authorized_viewer() -> None:
    client, oidc, ops_store, service_order_dlv, _out_dlv = _build_delivery_pii_client()
    pii_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}
    unredacted = client.get(f"/api/v1/deliveries/{service_order_dlv.id}", headers=pii_headers)
    assert unredacted.status_code == 200
    assert unredacted.json()["request_payload_json"]["orderId"] == "SO-1"
    assert any(
        a.action == PlatformAuditAction.PII_RECORD_VIEW.value for a in ops_store.audit_entries
    )


@pytest.mark.unit
def test_delivery_detail_exposes_telemetry_payload_to_ops_viewer() -> None:
    client, oidc, _ops_store, _so_dlv, outage_dlv = _build_delivery_pii_client()
    viewer_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}
    tel_resp = client.get(f"/api/v1/deliveries/{outage_dlv.id}", headers=viewer_headers)
    assert tel_resp.status_code == 200
    assert tel_resp.json()["request_payload_json"]["outages"][0]["outageId"] == "ig_mev_1"
