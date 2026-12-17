"""Platform plugin contracts, pure-stdlib entry-point loader, and bundle composers.

Root package eagerly exports ONLY the pure-stdlib entry-point loader symbols; container-specific
API (``plugins.api``) and worker (``plugins.worker``) contracts are lazily resolved via PEP 562
``__getattr__`` so importing ``plugins`` or ``plugins.api`` in the pure-HTTP API container never
loads ``plugins.worker``.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

from plugins.loader import (
    API_PLUGIN_ENTRY_POINT_GROUP,
    WORKER_PLUGIN_ENTRY_POINT_GROUP,
    EntryPointPort,
    load_entry_point_factories,
)

if TYPE_CHECKING:
    from plugins.api import (
        DEFAULT_API_TITLE,
        ApiPluginBundle,
        ApiSolutionPlugin,
        CompositeDiscoveryCatalog,
        compose_api_plugin_bundle,
        load_api_plugins,
    )
    from plugins.worker import (
        WorkerPlatformContext,
        WorkerPluginBundle,
        WorkerSolutionPlugin,
        load_worker_plugins,
    )

_LAZY_EXPORTS: dict[str, str] = {
    "DEFAULT_API_TITLE": "plugins.api",
    "ApiPluginBundle": "plugins.api",
    "ApiSolutionPlugin": "plugins.api",
    "CompositeDiscoveryCatalog": "plugins.api",
    "compose_api_plugin_bundle": "plugins.api",
    "load_api_plugins": "plugins.api",
    "WorkerPlatformContext": "plugins.worker",
    "WorkerPluginBundle": "plugins.worker",
    "WorkerSolutionPlugin": "plugins.worker",
    "load_worker_plugins": "plugins.worker",
}


def __getattr__(name: str) -> object:
    target_module = _LAZY_EXPORTS.get(name)
    if target_module is None:
        raise AttributeError(f"module 'plugins' has no attribute {name!r}")
    mod = importlib.import_module(target_module)
    if name not in mod.__dict__:
        raise AttributeError(f"module '{target_module}' has no attribute {name!r}")
    value = mod.__dict__[name]
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))


__all__ = [
    "API_PLUGIN_ENTRY_POINT_GROUP",
    "DEFAULT_API_TITLE",
    "WORKER_PLUGIN_ENTRY_POINT_GROUP",
    "ApiPluginBundle",
    "ApiSolutionPlugin",
    "CompositeDiscoveryCatalog",
    "EntryPointPort",
    "WorkerPlatformContext",
    "WorkerPluginBundle",
    "WorkerSolutionPlugin",
    "compose_api_plugin_bundle",
    "load_api_plugins",
    "load_entry_point_factories",
    "load_worker_plugins",
]
