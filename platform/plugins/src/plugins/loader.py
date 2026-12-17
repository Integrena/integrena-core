"""Pure-stdlib PEP 621 entry-point plugin discovery with strict fail-closed validation."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from importlib import metadata
from typing import Protocol

API_PLUGIN_ENTRY_POINT_GROUP = "integrena.api_plugins"
WORKER_PLUGIN_ENTRY_POINT_GROUP = "integrena.worker_plugins"


class EntryPointPort(Protocol):
    """Minimal structural Protocol satisfied by stdlib importlib.metadata.EntryPoint."""

    @property
    def name(self) -> str: ...

    @property
    def value(self) -> str: ...

    def load(self) -> object: ...


def load_entry_point_factories(
    group: str,
    requested_names: Sequence[str],
    *,
    entry_points_fn: Callable[[str], Sequence[EntryPointPort]] | None = None,
) -> tuple[tuple[str, Callable[[], object]], ...]:
    """Resolve requested plugin factories by entry-point group (fail-closed on missing or duplicate).

    Uses pure Python stdlib ``importlib.metadata`` so this loader imposes zero third-party or
    runtime dependencies on either the API or worker container image.
    """
    clean_group = group.strip()
    if not clean_group:
        raise ValueError("Entry point group name must be non-empty.")

    normalized_requests: list[str] = []
    seen_requests: set[str] = set()
    for raw_name in requested_names:
        clean = raw_name.strip().lower()
        if not clean:
            raise ValueError("Requested solution plugin name must be non-empty.")
        if clean in seen_requests:
            raise ValueError(f"Duplicate requested solution plugin '{clean}'.")
        seen_requests.add(clean)
        normalized_requests.append(clean)

    if not normalized_requests:
        return ()

    resolver = (
        entry_points_fn
        if entry_points_fn is not None
        else lambda grp: tuple(metadata.entry_points(group=grp))
    )
    discovered = resolver(clean_group)
    by_name: dict[str, EntryPointPort] = {}
    for ep in discovered:
        ep_name = ep.name.strip().lower()
        if not ep_name:
            raise ValueError(
                f"Entry point in group '{clean_group}' ({ep.value}) has an empty name."
            )
        if ep_name in by_name:
            raise ValueError(
                f"Duplicate entry point '{ep_name}' registered in group '{clean_group}' "
                f"({by_name[ep_name].value} vs {ep.value})."
            )
        by_name[ep_name] = ep

    resolved: list[tuple[str, Callable[[], object]]] = []
    for name in normalized_requests:
        matched_ep = by_name.get(name)
        if matched_ep is None:
            installed = ", ".join(sorted(by_name)) or "<none>"
            raise ValueError(
                f"Requested solution plugin '{name}' is not installed in entry point group "
                f"'{clean_group}' (installed: {installed})."
            )
        loaded: object = matched_ep.load()
        if not callable(loaded):
            raise ValueError(
                f"Entry point '{name}' in group '{clean_group}' ({matched_ep.value}) is not callable."
            )
        resolved.append((name, loaded))
    return tuple(resolved)
