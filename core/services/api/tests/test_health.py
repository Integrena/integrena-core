"""Unit tests for api liveness contract."""

from __future__ import annotations

from fastapi.testclient import TestClient

from api import create_app
from config import RuntimeSettings


def test_healthz_returns_ok_status() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    client = TestClient(create_app(settings))
    response = client.get("/healthz")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["instance_id"] == "reference-sandbox"
    assert body["env"] == "local"
