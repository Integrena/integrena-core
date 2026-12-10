"""Cryptographically secure prefix-based identifier generation."""

from __future__ import annotations

import secrets


def generate_id(prefix: str, *, byte_length: int = 12) -> str:
    """Generate a prefixed cryptographically random URL-safe hex identifier."""
    raw_prefix = prefix.strip()
    if not raw_prefix or any(ch.isspace() for ch in raw_prefix) or raw_prefix.endswith("_"):
        raise ValueError(
            "ID prefix must be non-empty, contain no whitespace, and not end with '_'."
        )
    if isinstance(byte_length, bool) or byte_length <= 0:
        raise ValueError("byte_length must be a positive integer.")
    return f"{raw_prefix}_{secrets.token_hex(byte_length)}"
