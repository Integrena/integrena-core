"""Authenticated AES-256-GCM token encryption implementing security.TokenCipherPort."""

from __future__ import annotations

import base64
import binascii
import os
from collections.abc import Mapping
from typing import Protocol

import structlog
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from seedwork import DomainError, ErrorCategory, InternalError, Result

logger = structlog.get_logger(__name__)

_ENVELOPE_PREFIX = "v1:"
_NONCE_BYTES = 12
_GCM_TAG_BYTES = 16
_HKDF_INFO = b"oauth2-token-cipher-v1"
DEFAULT_TOKEN_CIPHER_SECRET_NAME = "oauth2_token_cipher_key"
DEFAULT_TOKEN_CIPHER_ENV_VAR = "INTEGRENA_TOKEN_CIPHER_KEY"


class TokenCipherPort(Protocol):
    """Symmetric authenticated encryption port for persisting OAuth2 tokens at rest."""

    def encrypt(self, plaintext: str) -> str: ...

    def decrypt(self, ciphertext: str) -> Result[str, DomainError]: ...


class TokenSecretLookupPort(Protocol):
    """Minimal structural port for resolving encryption key material from mounted secrets."""

    def get_secret(self, key: str) -> Result[str, DomainError]: ...


class AesGcmTokenCipher(TokenCipherPort):
    """Stateless AES-256-GCM cipher with random 96-bit nonces for encrypting OAuth2 tokens at rest."""

    def __init__(self, key_bytes: bytes) -> None:
        if len(key_bytes) != 32:
            raise ValueError("AES-256-GCM key_bytes must be exactly 32 bytes")
        self._aesgcm = AESGCM(key_bytes)

    @classmethod
    def from_passphrase(cls, passphrase: str) -> AesGcmTokenCipher:
        """Derive a domain-separated 256-bit AES key via HKDF-SHA256 from secret key material."""
        cleaned = passphrase.strip()
        if not cleaned:
            raise ValueError("Token cipher passphrase must be non-empty")
        derived = HKDF(
            algorithm=hashes.SHA256(),
            length=32,
            salt=None,
            info=_HKDF_INFO,
        ).derive(cleaned.encode("utf-8"))
        return cls(derived)

    def encrypt(self, plaintext: str) -> str:
        """Encrypt UTF-8 plaintext into a versioned ``v1:<urlsafe-b64>`` authenticated envelope."""
        nonce = os.urandom(_NONCE_BYTES)
        ciphertext = self._aesgcm.encrypt(nonce, plaintext.encode("utf-8"), None)
        encoded = base64.urlsafe_b64encode(nonce + ciphertext).decode("ascii")
        return f"{_ENVELOPE_PREFIX}{encoded}"

    def decrypt(self, ciphertext: str) -> Result[str, DomainError]:
        """Verify GCM tag and decrypt a ``v1:<urlsafe-b64>`` envelope without leaking secrets."""
        if not ciphertext.startswith(_ENVELOPE_PREFIX):
            return Result.fail(
                InternalError(
                    code="TOKEN_CIPHERTEXT_INVALID",
                    message="Stored token ciphertext is missing the expected version prefix.",
                    remediation_hint="Re-authenticate or trigger an OAuth2 token refresh.",
                )
            )
        encoded = ciphertext[len(_ENVELOPE_PREFIX) :]
        try:
            raw = base64.urlsafe_b64decode(encoded.encode("ascii"))
        except (ValueError, binascii.Error):
            return Result.fail(
                InternalError(
                    code="TOKEN_CIPHERTEXT_INVALID",
                    message="Stored token ciphertext is not valid base64.",
                    remediation_hint="Re-authenticate or trigger an OAuth2 token refresh.",
                )
            )
        if len(raw) < _NONCE_BYTES + _GCM_TAG_BYTES:
            return Result.fail(
                InternalError(
                    code="TOKEN_CIPHERTEXT_INVALID",
                    message="Stored token ciphertext is truncated.",
                    remediation_hint="Re-authenticate or trigger an OAuth2 token refresh.",
                )
            )
        nonce = raw[:_NONCE_BYTES]
        ct = raw[_NONCE_BYTES:]
        try:
            plaintext_bytes = self._aesgcm.decrypt(nonce, ct, None)
        except InvalidTag:
            return Result.fail(
                InternalError(
                    code="TOKEN_DECRYPT_FAILED",
                    message="Failed to verify authenticated OAuth2 token ciphertext.",
                    remediation_hint=(
                        "Verify the token encryption key has not changed, or re-fetch OAuth2 tokens."
                    ),
                )
            )
        try:
            return Result.ok(plaintext_bytes.decode("utf-8"))
        except UnicodeDecodeError:
            return Result.fail(
                InternalError(
                    code="TOKEN_DECRYPT_FAILED",
                    message="Decrypted token payload is not valid UTF-8.",
                    remediation_hint="Re-authenticate or trigger an OAuth2 token refresh.",
                )
            )


def resolve_token_cipher(
    *,
    secret_lookup: TokenSecretLookupPort | None = None,
    environ: Mapping[str, str] | None = None,
    secret_name: str = DEFAULT_TOKEN_CIPHER_SECRET_NAME,
    env_var: str = DEFAULT_TOKEN_CIPHER_ENV_VAR,
) -> AesGcmTokenCipher | None:
    """Resolve the shared AES-256-GCM cipher from mounted secrets or environment config.

    Local development environments MUST supply key material via ``.env``; production
    security code never synthesizes hardcoded fallback encryption keys.
    """
    key_material: str | None = None
    if secret_lookup is not None:
        sec_res = secret_lookup.get_secret(secret_name)
        if sec_res.is_ok:
            candidate = sec_res.unwrap().strip()
            if candidate:
                key_material = candidate
            else:
                logger.error("token_cipher_secret_blank", secret_name=secret_name)
        else:
            err = sec_res.unwrap_err()
            if err.category is not ErrorCategory.NOT_FOUND:
                logger.error(
                    "token_cipher_secret_lookup_failed",
                    secret_name=secret_name,
                    error_code=err.code,
                    error_category=err.category.value,
                )
    if key_material is None:
        env_map = os.environ if environ is None else environ
        env_val = env_map.get(env_var, "").strip()
        if env_val:
            key_material = env_val
    if key_material is None:
        return None
    return AesGcmTokenCipher.from_passphrase(key_material)


__all__ = [
    "DEFAULT_TOKEN_CIPHER_ENV_VAR",
    "DEFAULT_TOKEN_CIPHER_SECRET_NAME",
    "AesGcmTokenCipher",
    "TokenCipherPort",
    "TokenSecretLookupPort",
    "resolve_token_cipher",
]
