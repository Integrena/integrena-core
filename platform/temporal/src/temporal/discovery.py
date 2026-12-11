"""Startup-only workflow package discovery and tiered activity collector (outside sandbox).

Used exclusively by platform worker Composition Roots and CI replay gates to build
isolated Temporal workers from declarative ``@workflow_tier`` and ``@activity_tier`` tags.
Never imported inside deterministic Temporal workflow code.
"""

from __future__ import annotations

import importlib
import inspect
import pkgutil
from collections.abc import Iterator, Sequence
from pathlib import Path
from types import FunctionType, MethodType, ModuleType
from typing import Protocol, cast, runtime_checkable

from temporal.contracts import TemporalActivityFn, WorkflowTaskQueue
from temporal.registry import (
    ActivityQueueTarget,
    WorkflowCatalog,
    get_activity_tiers,
    get_workflow_tier,
    normalize_activity_queue_target,
    resolve_activity_name,
    resolve_workflow_type_name,
)


@runtime_checkable
class _NamedProtocol(Protocol):
    __name__: str


def _iter_public_modules(package: ModuleType) -> Iterator[ModuleType]:
    """Recursively yield ``package`` and all public submodules/subpackages deterministically.

    Skips private modules and subpackages (leading ``_``) before importing, supports PEP 420
    namespace subpackages, and propagates import errors fail-fast so broken workflow modules
    can never disappear silently at startup.
    """
    yield package
    spec = package.__spec__
    if spec is None or spec.submodule_search_locations is None:
        return

    discovered_children: dict[str, bool] = {}
    for mod_info in pkgutil.iter_modules(spec.submodule_search_locations):
        if not mod_info.name.startswith("_"):
            discovered_children[mod_info.name] = mod_info.ispkg

    for raw_loc in spec.submodule_search_locations:
        loc_path = Path(raw_loc)
        if not loc_path.is_dir():
            continue
        for entry in loc_path.iterdir():
            if (
                entry.is_dir()
                and entry.name not in discovered_children
                and not entry.name.startswith(("_", "."))
                and entry.name.isidentifier()
            ):
                discovered_children[entry.name] = True

    for child_name, is_pkg in sorted(discovered_children.items()):
        mod = importlib.import_module(f"{package.__name__}.{child_name}")
        if is_pkg:
            yield from _iter_public_modules(mod)
        else:
            yield mod


def discover_workflow_catalog(*packages: ModuleType) -> WorkflowCatalog:
    """Recursively scan all public modules of ``packages`` and build an immutable ``WorkflowCatalog``.

    Fails fast with ``ValueError`` if any ``@workflow.defn`` class inside ``packages`` is missing
    ``@workflow_tier(...)``, if any ``@workflow_tier(...)`` class is missing ``@workflow.defn``,
    or if two workflow classes declare the same Temporal workflow type name.
    """
    if not packages:
        raise ValueError("discover_workflow_catalog requires at least one package.")

    discovered: list[type[object]] = []
    seen_classes: set[type[object]] = set()
    for package in packages:
        spec = package.__spec__
        if spec is None or spec.submodule_search_locations is None:
            raise ValueError(
                f"Module '{package.__name__}' is not a package with discoverable submodules."
            )
        for mod in _iter_public_modules(package):
            for _, member in inspect.getmembers(mod, inspect.isclass):
                if member.__module__ != mod.__name__:
                    continue
                if member in seen_classes:
                    continue
                if (
                    resolve_workflow_type_name(member) is not None
                    or get_workflow_tier(member) is not None
                ):
                    seen_classes.add(member)
                    discovered.append(member)

    return WorkflowCatalog.from_workflows(discovered)


def _iter_handler_method_candidates(handler: object) -> Iterator[tuple[str, object]]:
    """Yield bound callable descriptors from ``handler`` without invoking ``@property`` getters."""
    owner_cls = type(handler)
    seen_attrs: set[str] = set()
    for base in owner_cls.__mro__:
        if base is object:
            continue
        for attr_name in sorted(base.__dict__.keys()):
            if attr_name in seen_attrs:
                continue
            if attr_name.startswith("__") and attr_name != "__call__":
                continue
            seen_attrs.add(attr_name)
            descriptor = base.__dict__[attr_name]
            if isinstance(descriptor, (FunctionType, staticmethod, classmethod)):
                bound = descriptor.__get__(handler, owner_cls)
                if attr_name == "__call__" and (
                    resolve_activity_name(bound) is None and not get_activity_tiers(bound)
                ):
                    continue
                yield attr_name, bound


def collect_activities_for_tier(
    handlers: Sequence[object],
    target: WorkflowTaskQueue | ActivityQueueTarget,
) -> tuple[TemporalActivityFn, ...]:
    """Extract all ``@activity.defn`` callables matching ``target`` from ``handlers``.

    Fails fast with:
    - ``TypeError`` if an uninstantiated class is passed instead of a handler instance.
    - ``ValueError`` if any ``@activity.defn`` callable lacks ``@activity_tier(...)``.
    - ``ValueError`` if any ``@activity_tier(...)`` callable is missing ``@activity.defn``.
    - ``ValueError`` if two collected activities share the same Temporal activity name.
    """
    resolved_target = normalize_activity_queue_target(target)
    matched: list[tuple[str, TemporalActivityFn]] = []
    seen_names: set[str] = set()

    for handler in handlers:
        if isinstance(handler, type):
            raise TypeError(
                f"Expected an instantiated activity handler or activity function, got class "
                f"'{handler.__qualname__}'. Instantiate it before passing to collect_activities_for_tier."
            )

        candidates: list[tuple[str, object]] = []
        if isinstance(handler, (FunctionType, MethodType)):
            fn_label = handler.__name__ if isinstance(handler, _NamedProtocol) else repr(handler)
            candidates.append((fn_label, handler))
        else:
            if callable(handler) and (
                resolve_activity_name(handler) is not None or bool(get_activity_tiers(handler))
            ):
                fn_label = (
                    handler.__name__ if isinstance(handler, _NamedProtocol) else repr(handler)
                )
                candidates.append((fn_label, handler))
            candidates.extend(_iter_handler_method_candidates(handler))

        owner_label = type(handler).__qualname__
        for attr_name, candidate in candidates:
            act_name = resolve_activity_name(candidate)
            declared_targets = get_activity_tiers(candidate)
            if act_name is None and not declared_targets:
                continue
            if act_name is None and declared_targets:
                targets_repr = ", ".join(t.value for t in declared_targets)
                raise ValueError(
                    f"Callable '{attr_name}' on '{owner_label}' is tagged with "
                    f"@activity_tier(({targets_repr!r})) but is missing @activity.defn."
                )
            if act_name is not None and not declared_targets:
                raise ValueError(
                    f"Activity '{act_name}' on '{owner_label}' is missing "
                    "@activity_tier(WorkflowTaskQueue.<TIER> | ActivityQueueTarget.<TARGET>)."
                )
            if resolved_target not in declared_targets or act_name is None:
                continue
            if act_name in seen_names:
                raise ValueError(
                    f"Duplicate Temporal activity name '{act_name}' collected for queue "
                    f"target '{resolved_target.value}'."
                )
            seen_names.add(act_name)
            matched.append((act_name, cast("TemporalActivityFn", candidate)))

    return tuple(fn for _, fn in sorted(matched, key=lambda item: item[0]))
