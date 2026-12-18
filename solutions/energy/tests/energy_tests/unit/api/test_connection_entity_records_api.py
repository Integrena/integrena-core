"""Focused SRP HTTP tests for connection-scoped entity record listing, ownership, and PII auditing."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from audit import PlatformAuditAction
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
)
from energy.entities.models import (
    CanonicalSyncEntityType,
    ConnectionCategory,
    Consumer,
    ConsumerType,
)

from ._energy_fakes import (
    InMemoryConnectionRepo,
    InMemoryEnergyOpsStore,
    InMemoryPlatformOpsStore,
    OidcTestHarness,
    build_energy_test_app,
)


@pytest.mark.unit
def test_connection_entity_records_endpoint_scopes_records_masks_pii() -> None:
    oidc = OidcTestHarness()
    energy_store = InMemoryEnergyOpsStore()
    platform_store = InMemoryPlatformOpsStore()
    conn_repo = InMemoryConnectionRepo()
    sap_conn = ConnectionSpec.create(
        slug="sap-conn-rec",
        name="SAP IS-U",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/sap",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_repo.connections[sap_conn.id] = sap_conn
    consumer_ent = ConnectionEntityConfig.create(
        connection_id=sap_conn.id,
        source_entity_name="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
    ).unwrap()
    conn_repo.entities[consumer_ent.id] = consumer_ent

    c_sap = Consumer.create(
        account_number="ACCT-CONN-1",
        full_name="Elena Rostova",
        consumer_type=ConsumerType.RESIDENTIAL,
        email="elena@utility.test",
        source_connection_id=sap_conn.id,
    ).unwrap()
    c_other = Consumer.create(
        account_number="ACCT-OTHER-2",
        full_name="Marcus Vance",
        consumer_type=ConsumerType.COMMERCIAL,
        source_connection_id="ig_con_foreign",
    ).unwrap()
    energy_store.consumers[c_sap.account_number] = c_sap
    energy_store.consumers[c_other.account_number] = c_other

    app = build_energy_test_app(
        authz_runtime=oidc.authz_runtime,
        energy_ops_store=energy_store,
        platform_ops_store=platform_store,
        connection_repo=conn_repo,
    )
    client = TestClient(app)

    masked_resp = client.get(
        f"/api/v1/connections/{sap_conn.id}/entities/{consumer_ent.id}/records",
        headers={"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"},
    )
    assert masked_resp.status_code == 200
    masked_body = masked_resp.json()
    assert masked_body["entity_key"] == "consumers"
    assert masked_body["total_count"] == 1
    assert masked_body["pii_masked"] is True
    assert masked_body["rows"][0]["account_number"] == "ACCT-CONN-1"
    assert masked_body["rows"][0]["full_name"] == "E*** R***"

    unmasked_resp = client.get(
        f"/api/v1/connections/{sap_conn.id}/entities/{consumer_ent.id}/records",
        headers={"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"},
    )
    assert unmasked_resp.status_code == 200
    unmasked_body = unmasked_resp.json()
    assert unmasked_body["pii_masked"] is False
    assert unmasked_body["rows"][0]["full_name"] == "Elena Rostova"
    assert platform_store.audit_entries[-1].action == PlatformAuditAction.PII_RECORD_VIEW.value


@pytest.mark.unit
def test_connection_entity_record_detail_enforces_ownership_audits_pii() -> None:
    oidc = OidcTestHarness()
    energy_store = InMemoryEnergyOpsStore()
    platform_store = InMemoryPlatformOpsStore()
    conn_repo = InMemoryConnectionRepo()
    sap_conn = ConnectionSpec.create(
        slug="sap-detail-rec",
        name="SAP IS-U Detail",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/sap",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_repo.connections[sap_conn.id] = sap_conn
    consumer_ent = ConnectionEntityConfig.create(
        connection_id=sap_conn.id,
        source_entity_name="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
    ).unwrap()
    conn_repo.entities[consumer_ent.id] = consumer_ent

    c_sap = Consumer.create(
        account_number="ACCT-OWNED",
        full_name="Elena Rostova",
        consumer_type=ConsumerType.RESIDENTIAL,
        source_connection_id=sap_conn.id,
    ).unwrap()
    c_foreign = Consumer.create(
        account_number="ACCT-FOREIGN",
        full_name="Foreign User",
        consumer_type=ConsumerType.RESIDENTIAL,
        source_connection_id="ig_con_foreign",
    ).unwrap()
    energy_store.consumers[c_sap.account_number] = c_sap
    energy_store.consumers[c_foreign.account_number] = c_foreign

    app = build_energy_test_app(
        authz_runtime=oidc.authz_runtime,
        energy_ops_store=energy_store,
        platform_ops_store=platform_store,
        connection_repo=conn_repo,
    )
    client = TestClient(app)
    admin_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}

    own_resp = client.get(
        f"/api/v1/connections/{sap_conn.id}/entities/{consumer_ent.id}/records/ACCT-OWNED",
        headers=admin_headers,
    )
    assert own_resp.status_code == 200
    assert own_resp.json()["pii_masked"] is False
    assert own_resp.json()["data"]["full_name"] == "Elena Rostova"
    assert platform_store.audit_entries[-1].action == PlatformAuditAction.PII_RECORD_VIEW.value

    foreign_resp = client.get(
        f"/api/v1/connections/{sap_conn.id}/entities/{consumer_ent.id}/records/ACCT-FOREIGN",
        headers=admin_headers,
    )
    assert foreign_resp.status_code == 404
    assert foreign_resp.json()["detail"]["code"] == "RECORD_NOT_FOUND"


@pytest.mark.unit
def test_connection_entity_records_rejects_mismatched_entity_ownership() -> None:
    oidc = OidcTestHarness()
    energy_store = InMemoryEnergyOpsStore()
    conn_repo = InMemoryConnectionRepo()
    conn_a = ConnectionSpec.create(
        slug="conn-a",
        name="Conn A",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/a",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_b = ConnectionSpec.create(
        slug="conn-b",
        name="Conn B",
        category=ConnectionCategory.GIS,
        vendor="esri_gis",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/b",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_repo.connections[conn_a.id] = conn_a
    conn_repo.connections[conn_b.id] = conn_b
    ent_b = ConnectionEntityConfig.create(
        connection_id=conn_b.id,
        source_entity_name="GridTopology",
        canonical_entity_type=CanonicalSyncEntityType.GRID_TOPOLOGY,
    ).unwrap()
    conn_repo.entities[ent_b.id] = ent_b

    app = build_energy_test_app(
        authz_runtime=oidc.authz_runtime,
        energy_ops_store=energy_store,
        platform_ops_store=InMemoryPlatformOpsStore(),
        connection_repo=conn_repo,
    )
    client = TestClient(app)
    resp = client.get(
        f"/api/v1/connections/{conn_a.id}/entities/{ent_b.id}/records",
        headers={"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"},
    )
    assert resp.status_code == 404
    assert resp.json()["detail"]["code"] == "CONNECTION_ENTITY_NOT_FOUND"
