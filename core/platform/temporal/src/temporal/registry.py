"""Sandbox-pure declarative workflow & activity tier metadata and immutable WorkflowCatalog.

Zero I/O and zero global mutable state: decorators attach immutable tier and required-activity
metadata directly onto workflow classes and activity callables so Composition Roots can build
isolated, startup-validated worker pools via ``WorkflowCatalog`` without hardcoded lists.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType, MethodType
from typing import Protocol, runtime_checkable

from temporalio.activity import _Definition as TemporalActivityDefinition
from temporalio.workflow import _Definition as TemporalWorkflowDefinition

from temporal.contracts import StreamDispatchMode, WorkflowTaskQueue

WORKFLOW_TIER_ATTR = "__integrena_workflow_tier__"
WORKFLOW_REQUIRED_ACTIVITIES_ATTR = "__integrena_workflow_required_activities__"
WORKFLOW_STREAM_TRIGGERS_ATTR = "__integrena_workflow_stream_triggers__"
ACTIVITY_TIERS_ATTR = "__integrena_activity_tiers__"
_TRIGGER_NAME_RE = re.compile(r"\A[a-z][a-z0-9_]{1,63}\Z")
_MAX_TOPIC_OR_GROUP_LEN = 249


class ActivityQueueTarget(StrEnum):
    """Target Temporal worker queue class for an activity method."""

    CRITICAL = "critical"
    DEFAULT = "default"
    BATCH = "batch"
    EGRESS = "egress"


@runtime_checkable
class TieredActivityProtocol(Protocol):
    """Runtime-checkable protocol for activity callables tagged with ``@activity_tier``."""

    __integrena_activity_tiers__: tuple[ActivityQueueTarget, ...]


@runtime_checkable
class _NamedCallableProtocol(Protocol):
    __name__: str


def normalize_activity_queue_target(
    target: WorkflowTaskQueue | ActivityQueueTarget,
) -> ActivityQueueTarget:
    """Normalize a ``WorkflowTaskQueue`` or ``ActivityQueueTarget`` into an ``ActivityQueueTarget``."""
    if isinstance(target, ActivityQueueTarget):
        return target
    if isinstance(target, WorkflowTaskQueue):
        return ActivityQueueTarget(target.value)
    raise TypeError(
        f"target must be WorkflowTaskQueue or ActivityQueueTarget, got {type(target).__name__}"
    )


def _normalize_required_activities(required_activities: Sequence[str]) -> tuple[str, ...]:
    if isinstance(required_activities, (str, bytes, bytearray)) or not isinstance(
        required_activities, Sequence
    ):
        raise TypeError(
            "required_activities must be a Sequence of activity name strings, "
            f"got {type(required_activities).__name__}"
        )
    normalized: set[str] = set()
    for raw_name in required_activities:
        if not isinstance(raw_name, str) or not raw_name.strip():
            raise ValueError("required_activities entries must be non-empty strings")
        normalized.add(raw_name.strip())
    return tuple(sorted(normalized))


def workflow_tier[W: type[object]](
    tier: WorkflowTaskQueue,
    *,
    required_activities: Sequence[str] = (),
) -> Callable[[W], W]:
    """Attach immutable tier and same-tier required activity metadata onto a workflow class."""
    if not isinstance(tier, WorkflowTaskQueue):
        raise TypeError(f"tier must be a WorkflowTaskQueue member, got {type(tier).__name__}")
    frozen_required = _normalize_required_activities(required_activities)

    def _decorator(workflow_cls: W) -> W:
        if not isinstance(workflow_cls, type):
            raise TypeError(
                f"@workflow_tier can only decorate classes, got {type(workflow_cls).__name__}"
            )
        if WORKFLOW_TIER_ATTR in workflow_cls.__dict__:
            raise ValueError(
                f"Workflow class '{workflow_cls.__qualname__}' is already decorated with "
                "@workflow_tier; duplicate decoration is forbidden."
            )
        type.__setattr__(workflow_cls, WORKFLOW_TIER_ATTR, tier)
        type.__setattr__(workflow_cls, WORKFLOW_REQUIRED_ACTIVITIES_ATTR, frozen_required)
        return workflow_cls

    return _decorator


@dataclass(frozen=True)
class _StreamTriggerDeclaration:
    trigger_name: str
    topic: str
    consumer_group: str
    max_batch_size: int
    max_batch_wait_ms: int
    dispatch_mode: StreamDispatchMode = StreamDispatchMode.EXECUTE_SYNC
    signal_name: str | None = None
    correlation_key_path: str | None = None
    fallback_correlation_key_paths: tuple[str, ...] = ()


@dataclass(frozen=True)
class WorkflowStreamTriggerSpec:
    """Validated declarative stream-to-workflow trigger attached to a ``@workflow_tier`` class."""

    trigger_name: str
    topic: str
    consumer_group: str
    workflow_cls: type[object]
    workflow_type_name: str
    task_queue: WorkflowTaskQueue
    max_batch_size: int = 1000
    max_batch_wait_ms: int = 200
    dispatch_mode: StreamDispatchMode = StreamDispatchMode.EXECUTE_SYNC
    signal_name: str | None = None
    correlation_key_path: str | None = None
    fallback_correlation_key_paths: tuple[str, ...] = ()


def _validate_non_empty_bounded(value: str, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string, got {type(value).__name__}")
    cleaned = value.strip()
    if not cleaned or len(cleaned) > _MAX_TOPIC_OR_GROUP_LEN:
        raise ValueError(
            f"{field_name} must be between 1 and {_MAX_TOPIC_OR_GROUP_LEN} non-whitespace chars."
        )
    return cleaned


def stream_trigger[W: type[object]](
    *,
    trigger_name: str,
    topic: str,
    consumer_group: str,
    max_batch_size: int = 1000,
    max_batch_wait_ms: int = 200,
    dispatch_mode: StreamDispatchMode = StreamDispatchMode.EXECUTE_SYNC,
    signal_name: str | None = None,
    correlation_key_path: str | None = None,
    fallback_correlation_key_paths: Sequence[str] = (),
) -> Callable[[W], W]:
    """Attach declarative Pub/Sub ingress trigger metadata onto a workflow class.

    A single workflow class may stack multiple ``@stream_trigger`` decorators provided every
    ``trigger_name`` is distinct (for example, one ``START_ASYNC`` command topic and one
    ``SIGNAL_WORKFLOW`` asynchronous callback topic).
    """
    normalized_name = trigger_name.strip().lower()
    if _TRIGGER_NAME_RE.fullmatch(normalized_name) is None:
        raise ValueError(
            f"Invalid stream trigger_name '{trigger_name}': must match [a-z][a-z0-9_]{{1,63}}."
        )
    clean_topic = _validate_non_empty_bounded(topic, field_name="topic")
    clean_group = _validate_non_empty_bounded(consumer_group, field_name="consumer_group")
    if isinstance(max_batch_size, bool) or max_batch_size < 1:
        raise ValueError("max_batch_size must be an integer >= 1.")
    if isinstance(max_batch_wait_ms, bool) or max_batch_wait_ms < 1:
        raise ValueError("max_batch_wait_ms must be an integer >= 1.")
    if not isinstance(dispatch_mode, StreamDispatchMode):
        raise TypeError(
            f"dispatch_mode must be a StreamDispatchMode member, got {type(dispatch_mode).__name__}"
        )

    clean_signal: str | None = None
    clean_corr_path: str | None = None
    clean_fallbacks: tuple[str, ...] = ()
    if dispatch_mode is StreamDispatchMode.SIGNAL_WORKFLOW:
        if signal_name is None or not isinstance(signal_name, str) or not signal_name.strip():
            raise ValueError(
                "signal_name must be a non-empty string when dispatch_mode is SIGNAL_WORKFLOW."
            )
        if (
            correlation_key_path is None
            or not isinstance(correlation_key_path, str)
            or not correlation_key_path.strip()
        ):
            raise ValueError(
                "correlation_key_path must be a non-empty string when dispatch_mode is SIGNAL_WORKFLOW."
            )
        clean_signal = _validate_non_empty_bounded(signal_name, field_name="signal_name")
        clean_corr_path = _validate_non_empty_bounded(
            correlation_key_path, field_name="correlation_key_path"
        )
        if isinstance(fallback_correlation_key_paths, (str, bytes, bytearray)) or not isinstance(
            fallback_correlation_key_paths, Sequence
        ):
            raise TypeError(
                "fallback_correlation_key_paths must be a Sequence of field path strings, "
                f"got {type(fallback_correlation_key_paths).__name__}"
            )
        clean_fallbacks = tuple(
            _validate_non_empty_bounded(p, field_name="fallback_correlation_key_paths")
            for p in fallback_correlation_key_paths
        )
    else:
        if (
            signal_name is not None
            or correlation_key_path is not None
            or fallback_correlation_key_paths
        ):
            raise ValueError(
                "signal_name, correlation_key_path, and fallback_correlation_key_paths are only valid when dispatch_mode is SIGNAL_WORKFLOW."
            )

    decl = _StreamTriggerDeclaration(
        trigger_name=normalized_name,
        topic=clean_topic,
        consumer_group=clean_group,
        max_batch_size=max_batch_size,
        max_batch_wait_ms=max_batch_wait_ms,
        dispatch_mode=dispatch_mode,
        signal_name=clean_signal,
        correlation_key_path=clean_corr_path,
        fallback_correlation_key_paths=clean_fallbacks,
    )

    def _decorator(workflow_cls: W) -> W:
        if not isinstance(workflow_cls, type):
            raise TypeError(
                f"@stream_trigger can only decorate classes, got {type(workflow_cls).__name__}"
            )
        existing_raw = workflow_cls.__dict__.get(WORKFLOW_STREAM_TRIGGERS_ATTR)
        existing_decls: tuple[_StreamTriggerDeclaration, ...] = ()
        if existing_raw is not None:
            if not isinstance(existing_raw, tuple) or not all(
                isinstance(item, _StreamTriggerDeclaration) for item in existing_raw
            ):
                raise TypeError(
                    f"Invalid {WORKFLOW_STREAM_TRIGGERS_ATTR} on '{workflow_cls.__qualname__}'."
                )
            existing_decls = existing_raw
        if any(item.trigger_name == decl.trigger_name for item in existing_decls):
            raise ValueError(
                f"Workflow class '{workflow_cls.__qualname__}' already declares @stream_trigger "
                f"'{decl.trigger_name}'; duplicate trigger_name is forbidden."
            )
        updated_decls = (decl, *existing_decls)
        type.__setattr__(workflow_cls, WORKFLOW_STREAM_TRIGGERS_ATTR, updated_decls)
        return workflow_cls

    return _decorator


def get_workflow_stream_triggers(
    workflow_cls: type[object],
) -> tuple[WorkflowStreamTriggerSpec, ...]:
    """Resolve all ``WorkflowStreamTriggerSpec`` declarations on a workflow class."""
    if not isinstance(workflow_cls, type):
        raise TypeError(f"workflow_cls must be a class, got {type(workflow_cls).__name__}")
    raw_decls = workflow_cls.__dict__.get(WORKFLOW_STREAM_TRIGGERS_ATTR)
    if raw_decls is None:
        return ()
    if not isinstance(raw_decls, tuple) or not all(
        isinstance(item, _StreamTriggerDeclaration) for item in raw_decls
    ):
        raise TypeError(
            f"Invalid {WORKFLOW_STREAM_TRIGGERS_ATTR} on '{workflow_cls.__qualname__}'."
        )
    decls = raw_decls
    wf_name = resolve_workflow_type_name(workflow_cls)
    if wf_name is None:
        raise ValueError(
            f"Workflow '{workflow_cls.__qualname__}' declares @stream_trigger but is missing @workflow.defn."
        )
    tier = get_workflow_tier(workflow_cls)
    if tier is None:
        raise ValueError(
            f"Workflow '{wf_name}' ({workflow_cls.__qualname__}) declares @stream_trigger "
            "but is missing @workflow_tier(WorkflowTaskQueue.<TIER>)."
        )
    return tuple(
        WorkflowStreamTriggerSpec(
            trigger_name=decl.trigger_name,
            topic=decl.topic,
            consumer_group=decl.consumer_group,
            workflow_cls=workflow_cls,
            workflow_type_name=wf_name,
            task_queue=tier,
            max_batch_size=decl.max_batch_size,
            max_batch_wait_ms=decl.max_batch_wait_ms,
            dispatch_mode=decl.dispatch_mode,
            signal_name=decl.signal_name,
            correlation_key_path=decl.correlation_key_path,
            fallback_correlation_key_paths=decl.fallback_correlation_key_paths,
        )
        for decl in decls
    )


def normalize_activity_queue_targets(
    target: WorkflowTaskQueue
    | ActivityQueueTarget
    | Sequence[WorkflowTaskQueue | ActivityQueueTarget],
) -> tuple[ActivityQueueTarget, ...]:
    """Normalize a single target or non-empty sequence of targets into a sorted, deduplicated tuple."""
    if isinstance(target, (ActivityQueueTarget, WorkflowTaskQueue)):
        return (normalize_activity_queue_target(target),)
    if isinstance(target, (str, bytes, bytearray)) or not isinstance(target, Sequence):
        raise TypeError(
            "target must be WorkflowTaskQueue, ActivityQueueTarget, or a Sequence thereof, "
            f"got {type(target).__name__}"
        )
    if not target:
        raise ValueError("target sequence must contain at least one queue target")
    seen: set[ActivityQueueTarget] = set()
    for item in target:
        if not isinstance(item, (ActivityQueueTarget, WorkflowTaskQueue)):
            raise TypeError(
                "target sequence entries must be WorkflowTaskQueue or ActivityQueueTarget, "
                f"got {type(item).__name__}"
            )
        seen.add(normalize_activity_queue_target(item))
    return tuple(sorted(seen, key=lambda item: item.value))


def activity_tier[**P, R](
    target: WorkflowTaskQueue
    | ActivityQueueTarget
    | Sequence[WorkflowTaskQueue | ActivityQueueTarget],
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Attach one or more immutable queue target tags onto a Temporal ``@activity.defn`` callable."""
    resolved = normalize_activity_queue_targets(target)

    def _decorator(fn: Callable[P, R]) -> Callable[P, R]:
        if isinstance(fn, (staticmethod, classmethod)):
            raise TypeError(
                "Place @staticmethod or @classmethod outermost (above @activity_tier and @activity.defn)."
            )
        if isinstance(fn, MethodType):
            raise TypeError(
                "@activity_tier cannot decorate a bound method; decorate the function on the class."
            )
        if not callable(fn):
            raise TypeError(f"@activity_tier can only decorate callables, got {type(fn).__name__}")
        if get_activity_tiers(fn):
            fn_name = fn.__name__ if isinstance(fn, _NamedCallableProtocol) else repr(fn)
            raise ValueError(
                f"Callable '{fn_name}' is already decorated with @activity_tier; "
                "duplicate decoration is forbidden."
            )
        try:
            object.__setattr__(fn, ACTIVITY_TIERS_ATTR, resolved)
        except AttributeError as exc:
            raise TypeError(
                f"@activity_tier cannot attach metadata to callable of type '{type(fn).__qualname__}' "
                "(e.g. __slots__ callable without __dict__)."
            ) from exc
        return fn

    return _decorator


def get_workflow_tier(workflow_cls: type[object]) -> WorkflowTaskQueue | None:
    """Return the own-class declared ``WorkflowTaskQueue`` for ``workflow_cls`` (no MRO leakage)."""
    if not isinstance(workflow_cls, type):
        raise TypeError(f"workflow_cls must be a class, got {type(workflow_cls).__name__}")
    raw = workflow_cls.__dict__.get(WORKFLOW_TIER_ATTR)
    if raw is None:
        return None
    if not isinstance(raw, WorkflowTaskQueue):
        raise TypeError(
            f"Invalid {WORKFLOW_TIER_ATTR} on '{workflow_cls.__qualname__}': "
            f"expected WorkflowTaskQueue, got {type(raw).__name__}"
        )
    return raw


def get_workflow_required_activities(workflow_cls: type[object]) -> tuple[str, ...]:
    """Return own-class same-tier required Temporal activity names declared on ``workflow_cls``."""
    if not isinstance(workflow_cls, type):
        raise TypeError(f"workflow_cls must be a class, got {type(workflow_cls).__name__}")
    raw = workflow_cls.__dict__.get(WORKFLOW_REQUIRED_ACTIVITIES_ATTR)
    if raw is None:
        return ()
    if not isinstance(raw, tuple) or not all(isinstance(item, str) for item in raw):
        raise TypeError(
            f"Invalid {WORKFLOW_REQUIRED_ACTIVITIES_ATTR} on '{workflow_cls.__qualname__}': "
            "expected tuple[str, ...]"
        )
    return raw


def get_activity_tiers(fn: object) -> tuple[ActivityQueueTarget, ...]:
    """Return declared ``ActivityQueueTarget`` values for ``fn``, or ``()`` if untagged."""
    target: object = fn.__func__ if isinstance(fn, MethodType) else fn
    if isinstance(target, TieredActivityProtocol):
        raw = target.__integrena_activity_tiers__
        if (
            not isinstance(raw, tuple)
            or not raw
            or not all(isinstance(item, ActivityQueueTarget) for item in raw)
        ):
            raise TypeError(
                f"Invalid {ACTIVITY_TIERS_ATTR} metadata: expected non-empty tuple[ActivityQueueTarget, ...], "
                f"got {type(raw).__name__}"
            )
        return raw
    return ()


def resolve_workflow_type_name(workflow_cls: type[object]) -> str | None:
    """Resolve the Temporal workflow type name from ``@workflow.defn``, or ``None`` if not a workflow."""
    if not isinstance(workflow_cls, type):
        return None
    defn = TemporalWorkflowDefinition.from_class(workflow_cls)
    if defn is None:
        return None
    if defn.name is None:
        raise ValueError(
            f"Dynamic workflow '{workflow_cls.__qualname__}' (@workflow.defn(dynamic=True)) "
            "is not supported in declarative WorkflowCatalog; register dynamic workflows explicitly."
        )
    return defn.name


def resolve_activity_name(fn: object) -> str | None:
    """Resolve the Temporal activity name from ``@activity.defn``, or ``None`` if not an activity."""
    if not callable(fn):
        return None
    defn = TemporalActivityDefinition.from_callable(fn)
    if defn is None:
        return None
    if defn.name is None:
        fn_label = fn.__name__ if isinstance(fn, _NamedCallableProtocol) else repr(fn)
        raise ValueError(
            f"Dynamic activity '{fn_label}' (@activity.defn(dynamic=True)) "
            "is not supported in declarative @activity_tier collection; register dynamic activities explicitly."
        )
    return defn.name


@dataclass(frozen=True)
class WorkflowCatalog:
    """Immutable, validated index of Temporal workflow classes grouped by ``WorkflowTaskQueue``."""

    _by_tier: Mapping[WorkflowTaskQueue, tuple[type[object], ...]]
    _all: tuple[type[object], ...]
    _type_names: Mapping[type[object], str]
    _required_activities: Mapping[type[object], tuple[str, ...]]
    _stream_triggers: Mapping[str, WorkflowStreamTriggerSpec]

    @classmethod
    def from_workflows(cls, workflows: Sequence[type[object]]) -> WorkflowCatalog:
        """Validate and freeze a sequence of ``@workflow_tier`` + ``@workflow.defn`` classes."""
        grouped: dict[WorkflowTaskQueue, list[tuple[str, type[object]]]] = {
            tier: [] for tier in WorkflowTaskQueue
        }
        seen_names: dict[str, type[object]] = {}
        type_names: dict[type[object], str] = {}
        required_map: dict[type[object], tuple[str, ...]] = {}
        trigger_map: dict[str, WorkflowStreamTriggerSpec] = {}

        for workflow_cls in workflows:
            if not isinstance(workflow_cls, type):
                raise TypeError(
                    f"WorkflowCatalog entries must be classes, got {type(workflow_cls).__name__}"
                )
            wf_name = resolve_workflow_type_name(workflow_cls)
            if wf_name is None:
                raise ValueError(
                    f"Workflow class '{workflow_cls.__qualname__}' is missing @workflow.defn."
                )
            tier = get_workflow_tier(workflow_cls)
            if tier is None:
                raise ValueError(
                    f"Workflow '{wf_name}' ({workflow_cls.__qualname__}) is missing "
                    "@workflow_tier(WorkflowTaskQueue.<TIER>)."
                )
            existing = seen_names.get(wf_name)
            if existing is not None:
                raise ValueError(
                    f"Duplicate Temporal workflow type name '{wf_name}' registered by "
                    f"'{existing.__qualname__}' and '{workflow_cls.__qualname__}'."
                )
            for trigger_spec in get_workflow_stream_triggers(workflow_cls):
                other = trigger_map.get(trigger_spec.trigger_name)
                if other is not None:
                    raise ValueError(
                        f"Duplicate stream trigger_name '{trigger_spec.trigger_name}' declared by "
                        f"'{other.workflow_cls.__qualname__}' and '{workflow_cls.__qualname__}'."
                    )
                trigger_map[trigger_spec.trigger_name] = trigger_spec
            seen_names[wf_name] = workflow_cls
            type_names[workflow_cls] = wf_name
            required_map[workflow_cls] = get_workflow_required_activities(workflow_cls)
            grouped[tier].append((wf_name, workflow_cls))

        frozen_tiers: dict[WorkflowTaskQueue, tuple[type[object], ...]] = {
            tier: tuple(wf_cls for _, wf_cls in sorted(entries, key=lambda item: item[0]))
            for tier, entries in grouped.items()
        }
        all_sorted = tuple(
            wf_cls for _, wf_cls in sorted(seen_names.items(), key=lambda item: item[0])
        )
        sorted_triggers = {k: trigger_map[k] for k in sorted(trigger_map)}
        return cls(
            _by_tier=MappingProxyType(frozen_tiers),
            _all=all_sorted,
            _type_names=MappingProxyType(type_names),
            _required_activities=MappingProxyType(required_map),
            _stream_triggers=MappingProxyType(sorted_triggers),
        )

    def stream_triggers(self) -> tuple[WorkflowStreamTriggerSpec, ...]:
        """Return all registered ``@stream_trigger`` specs in deterministic name order."""
        return tuple(self._stream_triggers.values())

    def stream_trigger(self, trigger_name: str) -> WorkflowStreamTriggerSpec | None:
        """Resolve one ``WorkflowStreamTriggerSpec`` by normalized ``trigger_name``."""
        return self._stream_triggers.get(trigger_name.strip().lower())

    def workflows_for_tier(self, tier: WorkflowTaskQueue) -> tuple[type[object], ...]:
        """Return all registered workflow classes assigned to ``tier`` in deterministic order."""
        if not isinstance(tier, WorkflowTaskQueue):
            raise TypeError(f"tier must be a WorkflowTaskQueue member, got {type(tier).__name__}")
        return self._by_tier[tier]

    def all_workflows(self) -> tuple[type[object], ...]:
        """Return all registered workflow classes across all tiers in deterministic order."""
        return self._all

    def workflow_type_names(self) -> Mapping[type[object], str]:
        """Return a read-only mapping from workflow class to registered Temporal type name."""
        return self._type_names

    def required_activities_for_workflow(self, workflow_cls: type[object]) -> tuple[str, ...]:
        """Return the same-tier required activity names declared on ``workflow_cls``."""
        if not isinstance(workflow_cls, type):
            raise TypeError(f"workflow_cls must be a class, got {type(workflow_cls).__name__}")
        return self._required_activities.get(workflow_cls, ())

    def validate_activities_for_tier(
        self,
        tier: WorkflowTaskQueue,
        activities: Sequence[object],
    ) -> None:
        """Fail fast if any workflow registered on ``tier`` lacks a required same-tier activity."""
        tier_workflows = self.workflows_for_tier(tier)
        if not tier_workflows:
            return
        registered_names: set[str] = {
            name for fn in activities if (name := resolve_activity_name(fn)) is not None
        }
        missing_report: list[str] = []
        for wf_cls in tier_workflows:
            required = self._required_activities.get(wf_cls, ())
            missing = [name for name in required if name not in registered_names]
            if missing:
                wf_name = self._type_names[wf_cls]
                missing_report.append(f"{wf_name} missing {missing}")
        if missing_report:
            joined = "; ".join(missing_report)
            raise ValueError(
                f"Worker pool for tier '{tier.value}' is missing required same-tier activities: "
                f"{joined}."
            )
