"""Unit tests for local modular dev simulator mounts, discovery pagination, and Control Plane."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from simulators.common.world import FleetScale
from simulators.dev_server import create_local_simulators_app


@pytest.mark.unit
def test_dev_simulator_health_lists_all_ten_isolated_components() -> None:
    client = TestClient(create_local_simulators_app(scale=FleetScale.MINI))
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert set(body["simulators"]) == {
        "hes_landis_gyr",
        "hes_itron",
        "hes_siemens",
        "hes_zonos",
        "cis_sap_isu",
        "gis_esri",
        "eam_maximo",
        "mdm_oracle",
        "mdm_itron_ee",
        "oms_core",
    }
    assert body["control_plane"] == "/sim"


@pytest.mark.unit
def test_eam_simulator_entity_discovery_paginates_meter_assets() -> None:
    client = TestClient(create_local_simulators_app(scale=FleetScale.MINI))
    resp = client.get("/eam/maximo/discovery/entities/MeterAssets?page_size=25")
    assert resp.status_code == 200
    body = resp.json()
    assert body["entity"] == "MeterAssets"
    assert body["has_more"] is False
    assert len(body["records"]) == 20


@pytest.mark.unit
def test_cis_gis_enforce_strict_entity_ownership() -> None:
    client = TestClient(create_local_simulators_app(scale=FleetScale.MINI))
    cis_ok = client.get("/cis/sap-isu/discovery/entities/ServiceOrders?page_size=5")
    assert cis_ok.status_code == 200
    assert cis_ok.json()["has_more"] is True
    assert len(cis_ok.json()["records"]) == 5

    gis_reject = client.get("/gis/esri/discovery/entities/ServiceOrders")
    assert gis_reject.status_code == 404
    assert gis_reject.json()["error"] == "ENTITY_NOT_OWNED_BY_COMPONENT"


@pytest.mark.unit
def test_component_health_routes_reflect_faulted_profile() -> None:
    client = TestClient(create_local_simulators_app(scale=FleetScale.MINI))
    assert client.get("/cis/sap-isu/health").status_code == 200
    assert client.get("/gis/esri/health").status_code == 200

    assert (
        client.patch(
            "/sim/components/cis_sap_isu",
            json={"health_profile": "FAULTED"},
        ).status_code
        == 200
    )
    assert client.get("/cis/sap-isu/health").status_code == 503
    assert client.get("/gis/esri/health").status_code == 200


@pytest.mark.unit
def test_dev_server_lifespan_starts_stops_auto_emit_supervisor() -> None:
    app = create_local_simulators_app(scale=FleetScale.MINI, auto_emit=True)
    with TestClient(app) as client:
        assert app.state.simulator_supervisor.is_running is True
        assert client.get("/health").status_code == 200
    assert app.state.simulator_supervisor.is_running is False
