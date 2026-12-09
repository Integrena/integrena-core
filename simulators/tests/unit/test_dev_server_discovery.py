"""Unit tests for local unified dev simulator master-data discovery endpoints."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from simulators.dev_server import create_local_simulators_app


@pytest.mark.unit
def test_dev_simulator_entity_batch_sets_has_more_false() -> None:
    client = TestClient(create_local_simulators_app())
    resp = client.get("/enterprise/discovery/entities/MeterAssets")
    assert resp.status_code == 200
    body = resp.json()
    assert body["entity"] == "MeterAssets"
    assert body["has_more"] is False
    assert len(body["records"]) > 0
