"""Constant-time HMAC-SHA256 webhook signing, key-rotation verification, and replay-window validation."""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Sequence
from datetime import UTC, datetime

from seedwork import AuthenticationError, DomainError, InternalError, Result, ValidationError

_SHA256_HEX_LENGTH = 64


class TimestampWindowValidator:
    """Rejects replayed or clock-skewed webhook timestamps outside an asymmetric tolerance window."""

    def __init__(
        self,
        *,
        max_past_seconds: int = 300,
        max_future_seconds: int = 30,
    ) -> None:
        if max_past_seconds <= 0:
            raise ValueError("max_past_seconds must be positive")
        if max_future_seconds <= 0:
            raise ValueError("max_future_seconds must be positive")
        self._max_past_seconds = max_past_seconds
        self._max_future_seconds = max_future_seconds

    def validate(
        self,
        timestamp_unix: int,
        *,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        if isinstance(timestamp_unix, bool) or timestamp_unix < 0:
            return Result.fail(
                AuthenticationError(
                    code="INVALID_WEBHOOK_TIMESTAMP",
                    message="Webhook timestamp_unix must be a non-negative integer epoch.",
                    remediation_hint="Parse X-Integrena-Timestamp as a non-negative integer Unix epoch.",
                )
            )
        current = now_utc or datetime.now(UTC)
        if current.tzinfo is None or current.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="now_utc must be timezone-aware UTC.",
                    remediation_hint="Pass an explicit UTC datetime.",
                )
            )
        now_epoch = int(current.astimezone(UTC).timestamp())
        age_seconds = now_epoch - timestamp_unix
        if age_seconds > self._max_past_seconds:
            return Result.fail(
                AuthenticationError(
                    code="WEBHOOK_TIMESTAMP_OUT_OF_WINDOW",
                    message=(
                        f"Webhook timestamp is {age_seconds}s in the past "
                        f"(max allowed past window: {self._max_past_seconds}s)."
                    ),
                    remediation_hint="Reject replayed webhook or check sender NTP clock sync.",
                )
            )
        if -age_seconds > self._max_future_seconds:
            return Result.fail(
                AuthenticationError(
                    code="WEBHOOK_TIMESTAMP_OUT_OF_WINDOW",
                    message=(
                        f"Webhook timestamp is {-age_seconds}s in the future "
                        f"(max allowed future drift: {self._max_future_seconds}s)."
                    ),
                    remediation_hint="Verify sender NTP clock sync.",
                )
            )
        return Result.ok(timestamp_unix)


class HmacSha256Signer:
    """Computes canonical ``timestamp.payload`` HMAC-SHA256 signatures returning Result."""

    def sign(
        self,
        *,
        secret: bytes,
        payload: bytes,
        timestamp_unix: int,
    ) -> Result[str, DomainError]:
        if not secret:
            return Result.fail(
                InternalError(
                    code="EMPTY_WEBHOOK_SECRET",
                    message="HMAC signing secret must not be empty.",
                    remediation_hint="Mount a non-empty webhook signing secret via SecretProviderPort.",
                )
            )
        if isinstance(timestamp_unix, bool) or timestamp_unix < 0:
            return Result.fail(
                AuthenticationError(
                    code="INVALID_WEBHOOK_TIMESTAMP",
                    message="timestamp_unix must be a non-negative integer epoch.",
                    remediation_hint="Use current UTC epoch seconds when signing webhooks.",
                )
            )
        signing_input = f"{timestamp_unix}.".encode("ascii") + payload
        digest_hex = hmac.new(secret, signing_input, hashlib.sha256).hexdigest()
        return Result.ok(digest_hex)


class HmacSha256Verifier:
    """Verifies HMAC-SHA256 webhook signatures in constant time with dual-key rotation support."""

    def __init__(
        self,
        *,
        max_past_seconds: int = 300,
        max_future_seconds: int = 30,
        signer: HmacSha256Signer | None = None,
    ) -> None:
        self._window = TimestampWindowValidator(
            max_past_seconds=max_past_seconds,
            max_future_seconds=max_future_seconds,
        )
        self._signer = signer or HmacSha256Signer()

    def verify(
        self,
        *,
        secret: bytes | Sequence[bytes],
        payload: bytes,
        timestamp_unix: int,
        provided_signature: str,
        now_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        candidate_secrets: tuple[bytes, ...] = (
            (secret,) if isinstance(secret, bytes) else tuple(secret)
        )
        if not candidate_secrets or any(not item for item in candidate_secrets):
            return Result.fail(
                InternalError(
                    code="EMPTY_WEBHOOK_SECRET",
                    message="Configured webhook HMAC secret list is empty or contains an empty key.",
                    remediation_hint="Mount non-empty active/previous signing secrets via SecretProviderPort.",
                )
            )
        ts_res = self._window.validate(timestamp_unix, now_utc=now_utc)
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())

        normalized = provided_signature.strip().lower()
        if normalized.startswith("sha256="):
            normalized = normalized[7:]
        provided_bytes = _decode_sha256_hex_safe(normalized)
        if provided_bytes is None:
            return Result.fail(
                AuthenticationError(
                    code="INVALID_WEBHOOK_SIGNATURE",
                    message="HMAC-SHA256 signature is malformed or contains non-hex characters.",
                    remediation_hint="Send a 64-character hex SHA-256 HMAC digest (optionally prefixed with sha256=).",
                )
            )

        matched = False
        for key_bytes in candidate_secrets:
            sign_res = self._signer.sign(
                secret=key_bytes,
                payload=payload,
                timestamp_unix=timestamp_unix,
            )
            if sign_res.is_err:
                return Result.fail(sign_res.unwrap_err())
            expected_bytes = bytes.fromhex(sign_res.unwrap())
            # Evaluate every configured rotation secret without short-circuiting.
            if hmac.compare_digest(expected_bytes, provided_bytes):
                matched = True

        if not matched:
            return Result.fail(
                AuthenticationError(
                    code="INVALID_WEBHOOK_SIGNATURE",
                    message="HMAC-SHA256 signature verification failed.",
                    remediation_hint="Verify shared signing secret and raw request body bytes.",
                )
            )
        return Result.ok(True)


def _decode_sha256_hex_safe(hex_str: str) -> bytes | None:
    if (
        len(hex_str) != _SHA256_HEX_LENGTH
        or not hex_str.isascii()
        or any(ch.isspace() for ch in hex_str)
    ):
        return None
    try:
        decoded = bytes.fromhex(hex_str)
    except ValueError:
        return None
    return decoded if len(decoded) == 32 else None
