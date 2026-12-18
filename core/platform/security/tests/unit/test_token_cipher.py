"""Pure SRP unit tests for AesGcmTokenCipher (AES-256-GCM authenticated token encryption)."""

from __future__ import annotations

import pytest

from security import AesGcmTokenCipher, resolve_token_cipher
from seedwork import DomainError, NotFoundError, Result


@pytest.mark.unit
def test_aes_gcm_token_cipher_round_trips_plaintext_with_unique_nonces() -> None:
    cipher = AesGcmTokenCipher.from_passphrase("utility-cell-secret-key-material")
    ct1 = cipher.encrypt("access-token-abc-123")
    ct2 = cipher.encrypt("access-token-abc-123")
    assert ct1 != ct2
    assert ct1.startswith("v1:")
    assert "access-token-abc-123" not in ct1

    dec1 = cipher.decrypt(ct1)
    dec2 = cipher.decrypt(ct2)
    assert dec1.is_ok and dec1.unwrap() == "access-token-abc-123"
    assert dec2.is_ok and dec2.unwrap() == "access-token-abc-123"


@pytest.mark.unit
def test_aes_gcm_token_cipher_rejects_wrong_key() -> None:
    cipher_a = AesGcmTokenCipher.from_passphrase("key-a")
    cipher_b = AesGcmTokenCipher.from_passphrase("key-b")
    ct = cipher_a.encrypt("secret-refresh-token")
    res = cipher_b.decrypt(ct)
    assert res.is_err
    assert res.unwrap_err().code == "TOKEN_DECRYPT_FAILED"
    assert res.unwrap_err().retryable is False


@pytest.mark.unit
def test_aes_gcm_token_cipher_rejects_tampered_ciphertext() -> None:
    cipher = AesGcmTokenCipher.from_passphrase("key-a")
    ct = cipher.encrypt("secret-refresh-token")
    flipped_last = "A" if ct[-1] != "A" else "B"
    res = cipher.decrypt(ct[:-1] + flipped_last)
    assert res.is_err
    assert res.unwrap_err().code in ("TOKEN_DECRYPT_FAILED", "TOKEN_CIPHERTEXT_INVALID")


@pytest.mark.unit
@pytest.mark.parametrize("bad_envelope", ["", "v2:abc", "v1:not!valid!base64!", "v1:AAAA"])
def test_aes_gcm_token_cipher_rejects_malformed_envelope(bad_envelope: str) -> None:
    cipher = AesGcmTokenCipher.from_passphrase("key-a")
    res = cipher.decrypt(bad_envelope)
    assert res.is_err
    assert res.unwrap_err().code == "TOKEN_CIPHERTEXT_INVALID"


@pytest.mark.unit
def test_aes_gcm_token_cipher_rejects_invalid_key_sizes() -> None:
    with pytest.raises(ValueError, match="32 bytes"):
        AesGcmTokenCipher(b"short-key")
    with pytest.raises(ValueError, match="non-empty"):
        AesGcmTokenCipher.from_passphrase("   ")


@pytest.mark.unit
def test_resolve_token_cipher_prefers_secret_over_env() -> None:
    class _SecretLookup:
        def __init__(self, value: str | None) -> None:
            self._value = value

        def get_secret(self, key: str) -> Result[str, DomainError]:
            _ = key
            if self._value is None:
                return Result.fail(
                    NotFoundError(
                        code="SECRET_NOT_FOUND",
                        message="missing",
                        remediation_hint="mount",
                    )
                )
            return Result.ok(self._value)

    from_secret = resolve_token_cipher(
        secret_lookup=_SecretLookup("secret-key"),
        environ={"INTEGRENA_TOKEN_CIPHER_KEY": "env-key"},
    )
    from_env = resolve_token_cipher(
        secret_lookup=_SecretLookup(None),
        environ={"INTEGRENA_TOKEN_CIPHER_KEY": "env-key"},
    )
    missing = resolve_token_cipher(
        secret_lookup=None,
        environ={},
    )
    assert from_secret is not None and from_env is not None
    assert missing is None
    assert from_secret.decrypt(from_env.encrypt("tok")).is_err
    assert from_env.decrypt(from_env.encrypt("tok")).unwrap() == "tok"
