"""Energy utility HES parsers, Enterprise adapters & AMI Silver sinks.

Subpackages are loaded lazily via PEP 562 ``__getattr__`` so importing lightweight
submodules does not eagerly pull heavy analytics/SOAP dependencies (``duckdb``,
``pyiceberg``, ``lxml``).
"""

from __future__ import annotations

import importlib
from types import ModuleType
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from energy_connectors import (
        enterprise,
        hes,
        parsers,
        ports,
        sinks,
    )
else:
    _SUBPACKAGES: frozenset[str] = frozenset({"enterprise", "hes", "parsers", "ports", "sinks"})

    def __getattr__(name: str) -> ModuleType:
        if name in _SUBPACKAGES:
            mod = importlib.import_module(f"energy_connectors.{name}")
            globals()[name] = mod
            return mod
        raise AttributeError(f"module 'energy_connectors' has no attribute {name!r}")

    def __dir__() -> list[str]:
        return sorted(set(globals()) | set(__all__))


__all__ = [
    "enterprise",
    "hes",
    "parsers",
    "ports",
    "sinks",
]
