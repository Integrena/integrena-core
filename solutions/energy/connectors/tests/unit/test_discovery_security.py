"""Pure unit security tests for entity discovery URL sanitization & auth credential redaction."""

from __future__ import annotations

from collections.abc import Callable, Mapping

import pytest

from connections import (
    ConnectionEntityConfig,
    ResolvedConnectionAuth,
    SyncMode,
)
from energy_canonical import CanonicalSyncEntityType
from energy_connectors.discovery import GenericRestDiscoveryConnector
from http_client import HttpResponseSnapshot
from seedwork import DomainError, JsonDict, Result, ValidationError


class _RecordingHttpClient:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = (method, headers, json_body, content, content_factory, params)
        self.calls.append(url)
        return Result.ok(
            HttpResponseSnapshot(
                status_code=200,
                headers={},
                body_bytes=b"{}",
                url=url,
                attempts=1,
            )
        )


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_entity",
    ["../admin/secrets", "entities/meters", "meters?dump=true", "meters#frag", "a\\b"],
)
async def test_fetch_entity_batch_rejects_path_traversal_entity_names(bad_entity: str) -> None:
    http = _RecordingHttpClient()
    connector = GenericRestDiscoveryConnector(http)
    res = await connector.fetch_entity_batch(
        "https://erp.utility.internal/api",
        entity_name=bad_entity,
    )
    assert res.is_err
    err = res.unwrap_err()
    assert isinstance(err, ValidationError)
    assert err.code == "INVALID_ENTITY_NAME"
    assert http.calls == []


@pytest.mark.unit
def test_resolved_connection_auth_redacts_headers_from_repr() -> None:
    auth = ResolvedConnectionAuth(
        headers={"Authorization": "Bearer super-secret-token-value"},
        access_token="super-secret-token-value",
    )
    rendered = repr(auth)
    assert "super-secret-token-value" not in rendered
    assert "Authorization" not in rendered


@pytest.mark.unit
def test_connection_entity_config_rejects_uri_traversal_source_name() -> None:
    res = ConnectionEntityConfig.create(
        connection_id="ig_con_1",
        source_entity_name="../../admin/keys",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        sync_mode=SyncMode.MANUAL,
    )
    assert res.is_err
    err = res.unwrap_err()
    assert isinstance(err, ValidationError)
    assert err.code == "INVALID_SOURCE_ENTITY_NAME"
