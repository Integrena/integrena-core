"""Unit tests for TenantScopedObjectStorage and TenantScopedSecretProvider isolation."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from secret_store import SecretProviderPort
from seedwork import DomainError, NotFoundError, Result
from sharding.adapters.object_storage import TenantScopedObjectStorage
from sharding.adapters.secret_provider import TenantScopedSecretProvider
from sharding.domain.context import TenantContext, bound_tenant_context
from storage.adapters import ObstoreObjectStorage
from storage.ports import CompressionCodec, StorageLayer


class _InMemorySecretProvider(SecretProviderPort):
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = dict(secrets)

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        val = self._secrets.get(secret_ref)
        if val is None:
            return Result.fail(
                NotFoundError(code="SECRET_NOT_FOUND", message=f"Missing secret '{secret_ref}'.")
            )
        return Result.ok(val)


@pytest.mark.unit
async def test_tenant_scoped_object_storage_enforces_prefix_isolation() -> None:
    inner = ObstoreObjectStorage.from_cell_config(
        scheme="memory",
        endpoint="memory://sharding-storage-test",
        bucket="",
        allow_http=True,
    )
    scoped = TenantScopedObjectStorage(inner=inner, base_uri="memory://sharding-storage-test")

    # Fail closed when TenantContext is unbound
    unbound_res = await scoped.put_bytes("events/test.json", b"{}")
    assert unbound_res.is_err
    assert unbound_res.unwrap_err().code == "MISSING_TENANT_CONTEXT"

    ts = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
    with bound_tenant_context(TenantContext(tenant_id="acme", app_slug="platform")):
        put_res = await scoped.put_partitioned(
            layer=StorageLayer.BRONZE,
            stream_name="webhook",
            batch_id="evt_01",
            data=b'{"meter":"m1"}',
            extension="json",
            compression=CompressionCodec.ZSTD,
            partition_date_utc=ts,
        )
        assert put_res.is_ok
        stored_uri = put_res.unwrap()
        assert "tenants/acme/bronze/" in stored_uri

        got_res = await scoped.get_bytes(stored_uri)
        assert got_res.is_ok
        assert len(got_res.unwrap()) > 0

        assert (await scoped.exists(stored_uri)).unwrap() is True
        raw_res = await scoped.put_bytes("raw/hello.txt", b"hello-world")
        assert raw_res.is_ok
        assert (
            await scoped.get_byte_range("raw/hello.txt", offset=0, length=5)
        ).unwrap() == b"hello"
        stream_res = await scoped.open_read_stream("raw/hello.txt")
        assert stream_res.is_ok
        chunks = [chunk async for chunk in stream_res.unwrap()]
        assert b"".join(chunks) == b"hello-world"
        assert (await scoped.delete("raw/hello.txt")).unwrap() is True
        assert (await scoped.exists("raw/hello.txt")).unwrap() is False

        empty_res = await scoped.get_bytes("")
        assert empty_res.is_err
        assert empty_res.unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"

        list_res = await scoped.iter_keys("bronze/")
        assert list_res.is_ok
        assert any(stored_uri.endswith(key) for key in list_res.unwrap())

        traversal_res = await scoped.get_bytes("tenants/acme/../other/secret.json")
        assert traversal_res.is_err
        assert traversal_res.unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"

        cross_dir_res = await scoped.get_bytes("tenants/rival/secret.json")
        assert cross_dir_res.is_err
        assert cross_dir_res.unwrap_err().code == "CROSS_TENANT_STORAGE_ACCESS_DENIED"

    with bound_tenant_context(TenantContext(tenant_id="rival", app_slug="platform")):
        cross_res = await scoped.get_bytes(stored_uri)
        assert cross_res.is_err
        assert cross_res.unwrap_err().code == "CROSS_TENANT_STORAGE_ACCESS_DENIED"


@pytest.mark.unit
def test_tenant_scoped_secret_provider_blocks_cross_tenant_paths() -> None:
    inner = _InMemorySecretProvider(
        {
            "tenants__acme__webhook_hmac": "acme-secret-val",
            "tenants__rival__webhook_hmac": "rival-secret-val",
        }
    )
    scoped = TenantScopedSecretProvider(inner=inner)

    assert scoped.get_secret("webhook_hmac").unwrap_err().code == "MISSING_TENANT_CONTEXT"

    with bound_tenant_context(TenantContext(tenant_id="acme", app_slug="platform")):
        assert scoped.get_secret("webhook_hmac").unwrap() == "acme-secret-val"
        bad_slash = scoped.get_secret("tenants/rival/webhook_hmac")
        assert bad_slash.is_err
        assert bad_slash.unwrap_err().code == "INVALID_TENANT_SECRET_REF"
