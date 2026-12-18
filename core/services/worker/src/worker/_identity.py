"""Shared worker process & client identity generation helpers."""

from __future__ import annotations

import os
import secrets
import socket


def unique_runtime_identity(prefix: str) -> str:
    """Build a collision-free Temporal worker/client or Kafka client identity per replica."""
    host = socket.gethostname().strip()[:32] or "worker"
    return f"{prefix}-{host}-{os.getpid()}-{secrets.token_hex(3)}"


__all__ = ["unique_runtime_identity"]
