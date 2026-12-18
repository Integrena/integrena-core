"""SRP unit tests for declarative @workflow_tier, @activity_tier, WorkflowCatalog, and discovery."""

from __future__ import annotations

import importlib
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from types import ModuleType
from typing import cast

import pytest
from temporalio import activity, workflow
from temporalio.common import RawValue

from temporal import (
    ActivityQueueTarget,
    StreamDispatchMode,
    WorkflowCatalog,
    WorkflowTaskQueue,
    activity_tier,
    collect_activities_for_tier,
    discover_workflow_catalog,
    get_activity_tiers,
    get_workflow_required_activities,
    get_workflow_stream_triggers,
    get_workflow_tier,
    resolve_activity_name,
    resolve_workflow_type_name,
    stream_trigger,
    workflow_tier,
)


@workflow_tier(
    WorkflowTaskQueue.CRITICAL,
    required_activities=("test.critical_alert",),
)
@workflow.defn(name="test.CriticalAlertWorkflow")
class _CriticalAlertWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@workflow.defn(name="test.DefaultSyncWorkflow")
@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=("test.plan_slices",),
)
class _DefaultSyncWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@workflow.defn(name="test.UntaggedWorkflow")
class _UntaggedWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@workflow_tier(WorkflowTaskQueue.BATCH)
class _MissingDefnWorkflow:
    pass


@workflow_tier(WorkflowTaskQueue.DEFAULT)
@workflow.defn(name="test.DefaultSyncWorkflow")
class _DuplicateNameWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "dup"


class _NonWorkflowSubclass(_DefaultSyncWorkflow):
    pass


@workflow.defn(name="test.UntaggedSubclassWorkflow")
class _UntaggedSubclassWorkflow(_DefaultSyncWorkflow):
    @workflow.run
    async def run(self) -> str:
        return "sub"


class _SampleActivityHandler:
    @property
    def exploding_property(self) -> str:
        raise AssertionError("collect_activities_for_tier must never evaluate @property getters")

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name="test.plan_slices")
    async def plan_slices(self) -> str:
        return "planned"

    @activity.defn(name="test.deliver_batch")
    @activity_tier(ActivityQueueTarget.BATCH)
    async def deliver_batch(self) -> str:
        return "delivered"

    @activity_tier(ActivityQueueTarget.EGRESS)
    @activity.defn(name="test.dispatch_slice")
    async def dispatch_slice(self) -> str:
        return "dispatched"

    @staticmethod
    @activity_tier(WorkflowTaskQueue.CRITICAL)
    @activity.defn(name="test.critical_alert")
    async def critical_alert() -> str:
        return "alerted"

    @classmethod
    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name="test.classmethod_act")
    async def classmethod_act(cls) -> str:
        return cls.__name__

    def helper_not_activity(self) -> str:
        return "helper"


class _UntaggedActivityHandler:
    @activity.defn(name="test.forgot_tier")
    async def forgot_tier(self) -> str:
        return "oops"


class _DanglingTierActivityHandler:
    @activity_tier(WorkflowTaskQueue.DEFAULT)
    async def forgot_defn(self) -> str:
        return "oops"


class _DuplicateActivityHandler:
    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name="test.plan_slices")
    async def plan_slices_copy(self) -> str:
        return "dup"


@activity_tier(WorkflowTaskQueue.DEFAULT)
@activity.defn(name="test.standalone_activity")
async def _standalone_activity() -> str:
    return "standalone"


@activity_tier(WorkflowTaskQueue.DEFAULT)
async def _dangling_standalone_activity() -> str:
    return "dangling"


@pytest.mark.unit
def test_workflow_tier_works_above_or_below_workflow_defn() -> None:
    assert get_workflow_tier(_CriticalAlertWorkflow) is WorkflowTaskQueue.CRITICAL
    assert get_workflow_tier(_DefaultSyncWorkflow) is WorkflowTaskQueue.DEFAULT
    assert get_workflow_tier(_UntaggedWorkflow) is None
    assert get_workflow_required_activities(_CriticalAlertWorkflow) == ("test.critical_alert",)
    assert get_workflow_required_activities(_DefaultSyncWorkflow) == ("test.plan_slices",)
    assert resolve_workflow_type_name(_CriticalAlertWorkflow) == "test.CriticalAlertWorkflow"
    assert resolve_workflow_type_name(_DefaultSyncWorkflow) == "test.DefaultSyncWorkflow"
    assert resolve_workflow_type_name(_MissingDefnWorkflow) is None


@pytest.mark.unit
def test_workflow_tier_does_not_leak_across_class_inheritance() -> None:
    assert get_workflow_tier(_NonWorkflowSubclass) is None
    assert get_workflow_tier(_UntaggedSubclassWorkflow) is None
    assert get_workflow_required_activities(_NonWorkflowSubclass) == ()
    with pytest.raises(ValueError, match="missing @workflow_tier"):
        WorkflowCatalog.from_workflows((_UntaggedSubclassWorkflow,))


@pytest.mark.unit
def test_workflow_tier_rejects_duplicate_decoration() -> None:
    with pytest.raises(ValueError, match="already decorated with @workflow_tier"):

        @workflow_tier(WorkflowTaskQueue.CRITICAL)
        @workflow_tier(WorkflowTaskQueue.DEFAULT)
        class _DoubleWorkflow:
            pass


@pytest.mark.unit
def test_activity_tier_rejects_duplicate_decoration() -> None:
    with pytest.raises(ValueError, match="already decorated with @activity_tier"):

        @activity_tier(WorkflowTaskQueue.CRITICAL)
        @activity_tier(WorkflowTaskQueue.DEFAULT)
        async def _double_act() -> str:
            return "nope"


@pytest.mark.unit
def test_activity_tier_rejects_wrapping_staticmethod() -> None:
    with pytest.raises(TypeError, match="outermost"):
        activity_tier(WorkflowTaskQueue.DEFAULT)(staticmethod(lambda: None))


@pytest.mark.unit
def test_activity_tier_rejects_wrapping_classmethod() -> None:
    def _sample_cm(cls: type[object]) -> str:
        return cls.__name__

    with pytest.raises(TypeError, match="outermost"):
        activity_tier(WorkflowTaskQueue.DEFAULT)(cast("Callable[[], str]", classmethod(_sample_cm)))


@pytest.mark.unit
def test_workflow_catalog_groups_workflows_deterministically_by_tier() -> None:
    catalog = WorkflowCatalog.from_workflows((_DefaultSyncWorkflow, _CriticalAlertWorkflow))
    assert catalog.workflows_for_tier(WorkflowTaskQueue.CRITICAL) == (_CriticalAlertWorkflow,)
    assert catalog.workflows_for_tier(WorkflowTaskQueue.DEFAULT) == (_DefaultSyncWorkflow,)
    assert catalog.workflows_for_tier(WorkflowTaskQueue.BATCH) == ()
    assert catalog.all_workflows() == (_CriticalAlertWorkflow, _DefaultSyncWorkflow)
    assert catalog.workflow_type_names()[_CriticalAlertWorkflow] == "test.CriticalAlertWorkflow"
    assert catalog.required_activities_for_workflow(_DefaultSyncWorkflow) == ("test.plan_slices",)


@pytest.mark.unit
def test_workflow_catalog_validates_required_activities_per_tier() -> None:
    catalog = WorkflowCatalog.from_workflows((_DefaultSyncWorkflow, _CriticalAlertWorkflow))
    handler = _SampleActivityHandler()
    default_acts = collect_activities_for_tier((handler,), WorkflowTaskQueue.DEFAULT)
    critical_acts = collect_activities_for_tier((handler,), WorkflowTaskQueue.CRITICAL)

    catalog.validate_activities_for_tier(WorkflowTaskQueue.DEFAULT, default_acts)
    catalog.validate_activities_for_tier(WorkflowTaskQueue.CRITICAL, critical_acts)

    with pytest.raises(ValueError, match=r"test\.CriticalAlertWorkflow"):
        catalog.validate_activities_for_tier(WorkflowTaskQueue.CRITICAL, ())

    with pytest.raises(ValueError, match=r"test\.plan_slices"):
        catalog.validate_activities_for_tier(WorkflowTaskQueue.DEFAULT, (_standalone_activity,))


@pytest.mark.unit
def test_workflow_catalog_rejects_untagged_workflow() -> None:
    with pytest.raises(ValueError, match="missing @workflow_tier"):
        WorkflowCatalog.from_workflows((_UntaggedWorkflow,))


@pytest.mark.unit
def test_workflow_catalog_rejects_missing_workflow_defn() -> None:
    with pytest.raises(ValueError, match=r"missing @workflow\.defn"):
        WorkflowCatalog.from_workflows((_MissingDefnWorkflow,))


@pytest.mark.unit
def test_workflow_catalog_rejects_duplicate_workflow_names() -> None:
    with pytest.raises(ValueError, match="Duplicate Temporal workflow type name"):
        WorkflowCatalog.from_workflows((_DefaultSyncWorkflow, _DuplicateNameWorkflow))


@pytest.mark.unit
def test_workflow_catalog_rejects_invalid_types() -> None:
    catalog = WorkflowCatalog.from_workflows((_DefaultSyncWorkflow,))
    with pytest.raises(TypeError, match="must be classes"):
        WorkflowCatalog.from_workflows(cast("tuple[type[object], ...]", ("not-a-class",)))
    with pytest.raises(TypeError, match="WorkflowTaskQueue"):
        catalog.workflows_for_tier(cast("WorkflowTaskQueue", "default"))


@pytest.mark.unit
def test_collect_activities_for_tier_isolates_queues_without_evaluating_properties() -> None:
    handler = _SampleActivityHandler()
    assert get_activity_tiers(handler.plan_slices) == (ActivityQueueTarget.DEFAULT,)
    assert get_activity_tiers(handler.deliver_batch) == (ActivityQueueTarget.BATCH,)
    assert get_activity_tiers(handler.dispatch_slice) == (ActivityQueueTarget.EGRESS,)
    assert get_activity_tiers(handler.critical_alert) == (ActivityQueueTarget.CRITICAL,)
    assert get_activity_tiers(handler.classmethod_act) == (ActivityQueueTarget.DEFAULT,)
    assert get_activity_tiers(handler.helper_not_activity) == ()
    assert resolve_activity_name(handler.helper_not_activity) is None

    default_acts = collect_activities_for_tier(
        (handler, _standalone_activity), WorkflowTaskQueue.DEFAULT
    )
    batch_acts = collect_activities_for_tier((handler,), WorkflowTaskQueue.BATCH)
    egress_acts = collect_activities_for_tier((handler,), ActivityQueueTarget.EGRESS)
    critical_acts = collect_activities_for_tier((handler,), WorkflowTaskQueue.CRITICAL)

    assert [resolve_activity_name(fn) for fn in default_acts] == [
        "test.classmethod_act",
        "test.plan_slices",
        "test.standalone_activity",
    ]
    assert [resolve_activity_name(fn) for fn in batch_acts] == ["test.deliver_batch"]
    assert [resolve_activity_name(fn) for fn in egress_acts] == ["test.dispatch_slice"]
    assert [resolve_activity_name(fn) for fn in critical_acts] == ["test.critical_alert"]


@pytest.mark.unit
def test_collect_activities_for_tier_fails_fast_on_untagged_activity() -> None:
    with pytest.raises(ValueError, match="missing @activity_tier"):
        collect_activities_for_tier((_UntaggedActivityHandler(),), WorkflowTaskQueue.DEFAULT)


@pytest.mark.unit
def test_collect_activities_for_tier_fails_fast_on_dangling_activity_tier_method() -> None:
    with pytest.raises(ValueError, match=r"missing @activity\.defn"):
        collect_activities_for_tier((_DanglingTierActivityHandler(),), WorkflowTaskQueue.DEFAULT)


@pytest.mark.unit
def test_collect_activities_for_tier_fails_fast_on_dangling_standalone_activity_tier() -> None:
    with pytest.raises(ValueError, match=r"missing @activity\.defn"):
        collect_activities_for_tier((_dangling_standalone_activity,), WorkflowTaskQueue.DEFAULT)


@pytest.mark.unit
def test_collect_activities_for_tier_rejects_uninstantiated_handler_class() -> None:
    with pytest.raises(TypeError, match="instantiated activity handler"):
        collect_activities_for_tier((_SampleActivityHandler,), WorkflowTaskQueue.DEFAULT)


@pytest.mark.unit
def test_collect_activities_for_tier_rejects_duplicate_activity_names() -> None:
    with pytest.raises(ValueError, match="Duplicate Temporal activity name"):
        collect_activities_for_tier(
            (_SampleActivityHandler(), _DuplicateActivityHandler()),
            WorkflowTaskQueue.DEFAULT,
        )


@pytest.mark.unit
def test_discover_workflow_catalog_rejects_non_package_module() -> None:
    plain_module = ModuleType("plain_non_package")
    with pytest.raises(ValueError, match="not a package"):
        discover_workflow_catalog(plain_module)


@pytest.mark.unit
def test_discover_workflow_catalog_scans_nested_subpackages_skipping_private(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pkg_root = tmp_path / "dyn_wf_pkg"
    nested = pkg_root / "nested"
    private_pkg = pkg_root / "_private_subpkg"
    nested.mkdir(parents=True)
    private_pkg.mkdir(parents=True)

    (pkg_root / "__init__.py").write_text("", encoding="utf-8")
    (nested / "__init__.py").write_text("", encoding="utf-8")
    (nested / "billing_wf.py").write_text(
        "from temporalio import workflow\n"
        "from temporal.contracts import WorkflowTaskQueue\n"
        "from temporal.registry import workflow_tier\n\n"
        "@workflow_tier(WorkflowTaskQueue.BATCH)\n"
        "@workflow.defn(name='dyn.NestedBillingWorkflow')\n"
        "class NestedBillingWorkflow:\n"
        "    @workflow.run\n"
        "    async def run(self) -> str:\n"
        "        return 'ok'\n",
        encoding="utf-8",
    )
    (private_pkg / "__init__.py").write_text(
        "raise RuntimeError('private subpackage must never be imported')\n",
        encoding="utf-8",
    )

    monkeypatch.syspath_prepend(str(tmp_path))
    try:
        pkg = importlib.import_module("dyn_wf_pkg")
        catalog = discover_workflow_catalog(pkg)
        assert [
            catalog.workflow_type_names()[wf]
            for wf in catalog.workflows_for_tier(WorkflowTaskQueue.BATCH)
        ] == ["dyn.NestedBillingWorkflow"]
    finally:
        for mod_name in list(sys.modules):
            if mod_name == "dyn_wf_pkg" or mod_name.startswith("dyn_wf_pkg."):
                sys.modules.pop(mod_name, None)


@pytest.mark.unit
def test_discover_workflow_catalog_scans_pep420_namespace_subpackages(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pkg_root = tmp_path / "ns_wf_root"
    ns_sub = pkg_root / "billing_ns"
    ns_sub.mkdir(parents=True)
    (pkg_root / "__init__.py").write_text("", encoding="utf-8")
    # Deliberately NO __init__.py inside billing_ns (PEP 420 namespace subpackage)
    (ns_sub / "export_wf.py").write_text(
        "from temporalio import workflow\n"
        "from temporal.contracts import WorkflowTaskQueue\n"
        "from temporal.registry import workflow_tier\n\n"
        "@workflow_tier(WorkflowTaskQueue.DEFAULT)\n"
        "@workflow.defn(name='ns.ExportWorkflow')\n"
        "class ExportWorkflow:\n"
        "    @workflow.run\n"
        "    async def run(self) -> str:\n"
        "        return 'ok'\n",
        encoding="utf-8",
    )

    monkeypatch.syspath_prepend(str(tmp_path))
    try:
        pkg = importlib.import_module("ns_wf_root")
        catalog = discover_workflow_catalog(pkg)
        assert [
            catalog.workflow_type_names()[wf]
            for wf in catalog.workflows_for_tier(WorkflowTaskQueue.DEFAULT)
        ] == ["ns.ExportWorkflow"]
    finally:
        for mod_name in list(sys.modules):
            if mod_name == "ns_wf_root" or mod_name.startswith("ns_wf_root."):
                sys.modules.pop(mod_name, None)


@pytest.mark.unit
def test_collect_activities_discovers_tagged_dunder_call_with_sibling_methods() -> None:
    class _CallableHandler:
        @activity_tier(WorkflowTaskQueue.DEFAULT)
        @activity.defn(name="test.callable_invoke")
        async def __call__(self) -> str:
            return "called"

        @activity_tier(WorkflowTaskQueue.DEFAULT)
        @activity.defn(name="test.callable_sibling")
        async def sibling(self) -> str:
            return "sibling"

    acts = collect_activities_for_tier((_CallableHandler(),), WorkflowTaskQueue.DEFAULT)
    assert [resolve_activity_name(fn) for fn in acts] == [
        "test.callable_invoke",
        "test.callable_sibling",
    ]


@pytest.mark.unit
@pytest.mark.parametrize("bad_required", [{"energy.a": True}, bytearray(b"abc"), 123, "energy.a"])
def test_workflow_tier_rejects_non_sequence_required_activities(bad_required: object) -> None:
    with pytest.raises(TypeError, match="Sequence of activity name strings"):
        workflow_tier(
            WorkflowTaskQueue.DEFAULT,
            required_activities=cast("tuple[str, ...]", bad_required),
        )


@workflow.defn(dynamic=True)
class _DynamicWorkflow:
    @workflow.run
    async def run(self, args: Sequence[RawValue]) -> str:
        _ = args
        return "dyn"


@activity.defn(dynamic=True)
async def _dynamic_act(args: Sequence[RawValue]) -> str:
    _ = args
    return "dyn"


@pytest.mark.unit
def test_resolve_rejects_dynamic_workflow_definition() -> None:
    with pytest.raises(ValueError, match="Dynamic workflow"):
        resolve_workflow_type_name(_DynamicWorkflow)


@pytest.mark.unit
def test_resolve_rejects_dynamic_activity_definition() -> None:
    with pytest.raises(ValueError, match="Dynamic activity"):
        resolve_activity_name(_dynamic_act)


@pytest.mark.unit
def test_activity_tier_rejects_bound_method_with_type_error() -> None:
    handler = _SampleActivityHandler()
    with pytest.raises(TypeError, match="bound method"):
        activity_tier(WorkflowTaskQueue.DEFAULT)(handler.helper_not_activity)


@pytest.mark.unit
def test_activity_tier_rejects_slotted_callable_with_type_error() -> None:
    class _SlottedCallable:
        __slots__ = ()

        def __call__(self) -> str:
            return "slotted"

    with pytest.raises(TypeError, match="__slots__"):
        activity_tier(WorkflowTaskQueue.DEFAULT)(_SlottedCallable())


@pytest.mark.unit
def test_activity_tier_supports_multi_tier_collection() -> None:
    class _SharedPlatformHandler:
        @activity_tier((WorkflowTaskQueue.CRITICAL, WorkflowTaskQueue.DEFAULT))
        @activity.defn(name="platform.shared_dispatch")
        async def shared_dispatch(self) -> str:
            return "ok"

    handler = _SharedPlatformHandler()
    assert get_activity_tiers(handler.shared_dispatch) == (
        ActivityQueueTarget.CRITICAL,
        ActivityQueueTarget.DEFAULT,
    )
    crit = collect_activities_for_tier((handler,), WorkflowTaskQueue.CRITICAL)
    default = collect_activities_for_tier((handler,), WorkflowTaskQueue.DEFAULT)
    batch = collect_activities_for_tier((handler,), WorkflowTaskQueue.BATCH)
    assert [resolve_activity_name(fn) for fn in crit] == ["platform.shared_dispatch"]
    assert [resolve_activity_name(fn) for fn in default] == ["platform.shared_dispatch"]
    assert batch == ()


@pytest.mark.unit
def test_activity_tier_rejects_empty_target_sequence() -> None:
    with pytest.raises(ValueError, match="at least one queue target"):
        activity_tier(())


@stream_trigger(
    trigger_name="meter_burst",
    topic="utility.meter.burst.v1",
    consumer_group="integrena-meter-burst-workers",
    max_batch_size=500,
    max_batch_wait_ms=150,
)
@workflow_tier(WorkflowTaskQueue.CRITICAL)
@workflow.defn(name="test.MeterBurstWorkflow")
class _MeterBurstWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@stream_trigger(
    trigger_name="dup_trigger",
    topic="utility.a.v1",
    consumer_group="g1",
)
@workflow.defn(name="test.MissingTierStreamWorkflow")
class _MissingTierStreamWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@stream_trigger(
    trigger_name="dup_trigger",
    topic="utility.b.v1",
    consumer_group="g2",
)
@workflow_tier(WorkflowTaskQueue.CRITICAL)
@workflow.defn(name="test.DupOneWorkflow")
class _DupOneWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@stream_trigger(
    trigger_name="dup_trigger",
    topic="utility.c.v1",
    consumer_group="g3",
)
@workflow_tier(WorkflowTaskQueue.CRITICAL)
@workflow.defn(name="test.DupTwoWorkflow")
class _DupTwoWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@pytest.mark.unit
def test_stream_trigger_registers_and_validates_on_workflow_catalog() -> None:
    specs = get_workflow_stream_triggers(_MeterBurstWorkflow)
    assert len(specs) == 1
    spec = specs[0]
    assert spec.trigger_name == "meter_burst"
    assert spec.topic == "utility.meter.burst.v1"
    assert spec.consumer_group == "integrena-meter-burst-workers"
    assert spec.workflow_type_name == "test.MeterBurstWorkflow"
    assert spec.task_queue is WorkflowTaskQueue.CRITICAL
    assert spec.max_batch_size == 500
    assert spec.max_batch_wait_ms == 150

    catalog = WorkflowCatalog.from_workflows((_MeterBurstWorkflow,))
    assert catalog.stream_triggers() == (spec,)
    assert catalog.stream_trigger("METER_BURST") == spec


@pytest.mark.unit
def test_stream_trigger_rejects_duplicate_and_missing_tier() -> None:
    with pytest.raises(ValueError, match="@workflow_tier"):
        get_workflow_stream_triggers(_MissingTierStreamWorkflow)

    with pytest.raises(ValueError, match="Duplicate stream trigger_name"):
        WorkflowCatalog.from_workflows((_DupOneWorkflow, _DupTwoWorkflow))


@stream_trigger(
    trigger_name="cmd_start",
    topic="demo.commands.inbound",
    consumer_group="g-cmd-start",
    dispatch_mode=StreamDispatchMode.START_ASYNC,
)
@stream_trigger(
    trigger_name="cmd_signal",
    topic="demo.downstream.responses",
    consumer_group="g-cmd-signal",
    dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
    signal_name="downstream_command_result",
    correlation_key_path="command_id",
    fallback_correlation_key_paths=("external_command_id",),
)
@workflow_tier(WorkflowTaskQueue.DEFAULT)
@workflow.defn(name="test.DualTriggerWorkflow")
class _DualTriggerWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@pytest.mark.unit
def test_stream_trigger_supports_multiple_distinct_triggers_on_one_workflow() -> None:
    triggers = get_workflow_stream_triggers(_DualTriggerWorkflow)
    assert len(triggers) == 2
    by_name = {t.trigger_name: t for t in triggers}
    assert by_name["cmd_start"].dispatch_mode is StreamDispatchMode.START_ASYNC
    assert by_name["cmd_start"].signal_name is None
    assert by_name["cmd_signal"].dispatch_mode is StreamDispatchMode.SIGNAL_WORKFLOW
    assert by_name["cmd_signal"].signal_name == "downstream_command_result"
    assert by_name["cmd_signal"].correlation_key_path == "command_id"
    assert by_name["cmd_signal"].fallback_correlation_key_paths == ("external_command_id",)

    catalog = WorkflowCatalog.from_workflows((_DualTriggerWorkflow,))
    assert len(catalog.stream_triggers()) == 2
    assert catalog.stream_trigger("cmd_start") == by_name["cmd_start"]
    assert catalog.stream_trigger("cmd_signal") == by_name["cmd_signal"]


@pytest.mark.unit
def test_stream_trigger_rejects_bare_string_fallback_correlation_paths() -> None:
    with pytest.raises(TypeError, match="fallback_correlation_key_paths"):
        stream_trigger(
            trigger_name="bad_fallbacks",
            topic="demo.downstream.responses",
            consumer_group="g-bad",
            dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
            signal_name="downstream_command_result",
            correlation_key_path="command_id",
            fallback_correlation_key_paths="external_command_id",
        )


@pytest.mark.unit
def test_stream_trigger_rejects_duplicate_name_on_same_workflow() -> None:
    with pytest.raises(ValueError, match="duplicate trigger_name"):

        @stream_trigger(trigger_name="same_trig", topic="t1", consumer_group="g1")
        @stream_trigger(trigger_name="same_trig", topic="t2", consumer_group="g2")
        class _SameTriggerTwice:
            pass


@pytest.mark.unit
def test_stream_trigger_requires_signal_fields_for_signal_workflow_mode() -> None:
    with pytest.raises(ValueError, match="signal_name"):
        stream_trigger(
            trigger_name="bad_sig_one",
            topic="t1",
            consumer_group="g1",
            dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
            correlation_key_path="command_id",
        )
    with pytest.raises(ValueError, match="correlation_key_path"):
        stream_trigger(
            trigger_name="bad_sig_two",
            topic="t1",
            consumer_group="g1",
            dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
            signal_name="hes_command_result",
        )


@pytest.mark.unit
def test_stream_trigger_forbids_signal_fields_on_non_signal_modes() -> None:
    with pytest.raises(ValueError, match="only valid when dispatch_mode is SIGNAL_WORKFLOW"):
        stream_trigger(
            trigger_name="bad_start",
            topic="t1",
            consumer_group="g1",
            dispatch_mode=StreamDispatchMode.START_ASYNC,
            signal_name="unexpected",
        )
