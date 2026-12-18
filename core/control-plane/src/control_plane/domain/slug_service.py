"""Pure URL-safe tenant slug normalization and collision-variant generation."""

from __future__ import annotations

import re
import secrets

_NON_SLUG_RE = re.compile(r"[^a-z0-9-]+")
_MULTI_DASH_RE = re.compile(r"-{2,}")


def normalize_slug(raw_name: str, *, fallback: str = "tenant") -> str:
    """Normalize an arbitrary tenant display name or slug into a clean URL slug."""
    lowered = raw_name.strip().lower()
    dashed = _NON_SLUG_RE.sub("-", lowered)
    collapsed = _MULTI_DASH_RE.sub("-", dashed).strip("-")
    if len(collapsed) < 2:
        return fallback
    return collapsed[:48].rstrip("-") or fallback


def candidate_slugs(raw_name: str, *, max_variants: int = 10) -> tuple[str, ...]:
    """Generate deterministic primary slug + numeric collision variants + random suffix."""
    base = normalize_slug(raw_name)
    candidates: list[str] = [base]
    limit = max(1, max_variants)
    for idx in range(2, limit + 1):
        suffix = f"-{idx}"
        candidates.append(f"{base[: 56 - len(suffix)]}{suffix}")
    random_suffix = f"-{secrets.token_hex(3)}"
    candidates.append(f"{base[: 56 - len(random_suffix)]}{random_suffix}")
    return tuple(candidates)


__all__ = ["candidate_slugs", "normalize_slug"]
