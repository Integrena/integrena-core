"""SRP unit tests for ClaimCheckRouter object storage spilling and layer escape guards."""

from __future__ import annotations

import hashlib

import pytest

from storage import ClaimCheckEnvelope, ClaimCheckMode, StorageLayer
from storage.adapters import ObstoreObjectStorage
from storage.claim_check import ClaimCheckRouter


@pytest.mark.unit
async def test_claim_check_router_spills_streams_blocks_layer_escape() -> None:
    storage = ObstoreObjectStorage.in_memory()
    router = ClaimCheckRouter(storage, threshold_bytes=64, max_resolve_bytes=1024)

    small_env = (await router.route(stream_name="mdm", payload_bytes=b'{"ok":true}')).unwrap()
    assert small_env.mode is ClaimCheckMode.INLINE
    assert (await router.resolve_payload(small_env)).unwrap() == b'{"ok":true}'

    large_payload = b'{"meter":"MTR-1","kwh":1.5}\n' * 20
    large_env = (
        await router.route(stream_name="mdm", payload_bytes=large_payload, batch_id="ig_bat_cc1")
    ).unwrap()
    assert large_env.mode is ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK
    assert large_env.claim_check_uri is not None
    assert f"{StorageLayer.CLAIM_CHECK.value}/" in large_env.claim_check_uri
    assert f"{StorageLayer.SILVER.value}/" not in large_env.claim_check_uri
    assert (await router.resolve_payload(large_env)).unwrap() == large_payload

    # Uppercase SHA-256 normalized to lowercase on ClaimCheckEnvelope (M9)
    upper_env = ClaimCheckEnvelope(
        mode=ClaimCheckMode.INLINE,
        payload_sha256=hashlib.sha256(b"hi").hexdigest().upper(),
        payload_bytes_length=2,
        inline_bytes=b"hi",
    )
    assert upper_env.payload_sha256 == hashlib.sha256(b"hi").hexdigest()
    assert (await router.resolve_payload(upper_env)).unwrap() == b"hi"

    # Cross-layer escapes rejected strictly (C8)
    for bad_uri in (
        "silver/mdm/2026-11-01/b.json",
        "memory://integrena-cell/audit/claim-check/2026-11-01/b.json",
        "memory://integrena-cell/claim-check/../audit/secret.json",
        "memory://integrena-cell/claim-check/mdm/2026-11-01/b.json?sig=1",
    ):
        bad_env = ClaimCheckEnvelope(
            mode=ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK,
            payload_sha256="a" * 64,
            payload_bytes_length=10,
            claim_check_uri=bad_uri,
        )
        assert (
            await router.resolve_payload(bad_env)
        ).unwrap_err().code == "INVALID_CLAIM_CHECK_URI"

    # Oversized envelope rejected before storage I/O (M9)
    oversized_env = ClaimCheckEnvelope(
        mode=ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK,
        payload_sha256="a" * 64,
        payload_bytes_length=2048,
        claim_check_uri=large_env.claim_check_uri,
    )
    assert (
        await router.resolve_payload(oversized_env)
    ).unwrap_err().code == "DECOMPRESSION_LIMIT_EXCEEDED"

    # Declared size mismatch rejected
    bad_size_env = ClaimCheckEnvelope(
        mode=ClaimCheckMode.INLINE,
        payload_sha256=hashlib.sha256(b"hello").hexdigest(),
        payload_bytes_length=999,
        inline_bytes=b"hello",
    )
    assert (
        await router.resolve_payload(bad_size_env)
    ).unwrap_err().code == "CLAIM_CHECK_SIZE_MISMATCH"
