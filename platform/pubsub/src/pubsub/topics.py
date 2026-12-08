"""Strict broker-agnostic topic-identifier and DLQ-naming utilities."""

from __future__ import annotations

import re

_TOPIC_NAME_RE = re.compile(r"\A[A-Za-z0-9._-]{1,249}\Z")


def validate_topic_name(topic: str) -> str:
    """Validate a broker-agnostic topic/queue name against injection and Kafka limits."""
    cleaned = topic.strip()
    if not cleaned or cleaned in (".", "..") or _TOPIC_NAME_RE.fullmatch(cleaned) is None:
        raise ValueError(
            f"Invalid topic name '{topic}': must match [A-Za-z0-9._-]{{1,249}} and not be '.' or '..'."
        )
    return cleaned


def dlq_topic_for(topic: str) -> str:
    """Derive the deterministic Dead-Letter Queue topic name for a source topic."""
    cleaned = validate_topic_name(topic)
    if cleaned.endswith(".dlq"):
        return cleaned
    return validate_topic_name(f"{cleaned}.dlq")
