"""Unit tests for api liveness contract."""

from __future__ import annotations

from fastapi.testclient import TestClient

from integrena_api import create_app
from integrena_runtime import CellSettings


def test_healthz_returns_ok_status() -> None:
    settings = CellSettings.from_env({"INTEGRENA_ENV": "local"})
    client = TestClient(create_app(settings))
    response = client.get("/healthz")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["utility_id"] == "reference-sandbox"
    assert body["env"] == "local"
