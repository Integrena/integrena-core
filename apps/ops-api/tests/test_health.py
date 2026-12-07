"""Unit tests for ops-api liveness contract."""

from __future__ import annotations

from fastapi.testclient import TestClient

from integrena_ops_api import create_app


def test_healthz_returns_ok_status() -> None:
    client = TestClient(create_app())
    response = client.get("/healthz")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["utility_id"] == "reference-sandbox"
