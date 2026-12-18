"""Temporal time-skipping & Replayer determinism tests for Flow 1 (MdmHesExtractWorkflow)."""

from __future__ import annotations

import asyncio
import hashlib

import pytest
from temporalio.testing import WorkflowEnvironment

from energy.entities.models import (
    DeliveryMode,
    ExtractionJobStatus,
    ExtractionSliceStatus,
    HesVendor,
    MeterHesBinding,
)
from energy.workflows.activities import MdmExtractActivities
from energy.workflows.contracts import (
    MdmExtractWorkflowInput,
    PartialSlaPolicy,
    SliceBatchReadySignal,
    SliceFailedSignal,
)
from energy.workflows.definitions import (
    ENERGY_PASSTHROUGH_MODULES,
    HesVendorExtractChildWorkflow,
    MdmHesExtractWorkflow,
)
from energy.workflows.gateways.enterprise import MdmEgressRegistry
from energy.workflows.gateways.hes import HesConnectorRegistry
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_batch_worker,
    build_default_worker,
    build_egress_worker,
    replay_workflow_history_json,
)

from ._fakes import (
    FakeHesConnector,
    FakeMdmEgress,
    InMemoryExtractionJobRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
)


def _binding(serial: str, vendor: HesVendor, endpoint: str) -> MeterHesBinding:
    return MeterHesBinding.create(
        meter_serial=serial,
        hes_vendor=vendor.value,
        hes_endpoint_key=endpoint,
        hes_device_id=f"dev-{serial}",
    ).unwrap()


_MDM_WORKFLOW_CATALOG = WorkflowCatalog.from_workflows(
    (MdmHesExtractWorkflow, HesVendorExtractChildWorkflow)
)


@pytest.mark.narrow_integration
async def test_mdm_hes_extract_workflow_streaming_replayer_determinism() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _binding("M-LG-1", HesVendor.LANDIS_GYR, "lg-east"),
            _binding("M-IT-1", HesVendor.ITRON, "itron-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    hes_it = FakeHesConnector("itron")
    registry = HesConnectorRegistry((hes_lg, hes_it))
    silver_bytes = b"PAR1-silver-batch-bytes"
    silver_sha = hashlib.sha256(silver_bytes).hexdigest()
    storage = InMemoryObjectStorage({"silver/ami/b1.parquet": silver_bytes})
    mdm_egress = FakeMdmEgress()

    mdm_acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=registry,
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        client = env.client
        cmd_worker = build_default_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        bulk_worker = build_batch_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_worker = build_egress_worker(
            client=client,
            connection_slug=HesVendor.LANDIS_GYR.value,
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        it_worker = build_egress_worker(
            client=client,
            connection_slug=HesVendor.ITRON.value,
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )

        async with cmd_worker, bulk_worker, lg_worker, it_worker:
            handle = await client.start_workflow(
                MdmHesExtractWorkflow.run,
                MdmExtractWorkflowInput(
                    correlation_id="corr-stream-1",
                    requested_by_system="oracle_mdm",
                    range_start_iso="2026-06-01T00:00:00+00:00",
                    range_end_iso="2026-06-02T00:00:00+00:00",
                    meter_serials=["M-LG-1", "M-IT-1", "M-UNKNOWN"],
                    delivery_mode=DeliveryMode.STREAMING.value,
                    sla_timeout_seconds=3600,
                ),
                id="mdm-extract:corr-stream-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )

            for _ in range(50):
                if len(hes_lg.dispatched) == 1 and len(hes_it.dispatched) == 1:
                    break
                await asyncio.sleep(0.05)

            assert len(hes_lg.dispatched) == 1
            assert len(hes_it.dispatched) == 1

            lg_child = client.get_workflow_handle("corr-stream-1:hes:landis_gyr")
            it_child = client.get_workflow_handle("corr-stream-1:hes:itron")

            # Spoofed/unknown slice_id signal MUST be ignored without corrupting counts
            await lg_child.signal(
                HesVendorExtractChildWorkflow.slice_batch_ready,
                SliceBatchReadySignal(
                    slice_id="ig_slc_unknown_bogus",
                    batch_id="ig_bat_bogus",
                    silver_uri="silver/ami/b1.parquet",
                    record_count=1,
                    payload_sha256=silver_sha,
                    hes_vendor="landis_gyr",
                ),
            )
            await lg_child.signal(
                HesVendorExtractChildWorkflow.slice_batch_ready,
                SliceBatchReadySignal(
                    slice_id=hes_lg.dispatched[0].slice_id,
                    batch_id="ig_bat_lg1",
                    silver_uri="silver/ami/b1.parquet",
                    record_count=96,
                    payload_sha256=silver_sha,
                    hes_vendor="landis_gyr",
                ),
            )
            await it_child.signal(
                HesVendorExtractChildWorkflow.slice_failed,
                SliceFailedSignal(
                    slice_id=hes_it.dispatched[0].slice_id,
                    error_code="HES_EMPTY_FILE",
                    error_detail="Zero records returned",
                ),
            )

            summary = await handle.result()
            assert summary.status == ExtractionJobStatus.PARTIAL_SLA.value
            assert summary.total_slices == 2
            assert summary.completed_slices == 1
            assert summary.failed_slices == 1
            assert summary.unmapped_meter_count == 1
            assert len(mdm_egress.deliveries) == 1
            assert (
                job_repo.slices[hes_it.dispatched[0].slice_id].status
                is ExtractionSliceStatus.FAILED
            )

            progress = await handle.query(MdmHesExtractWorkflow.progress)
            assert progress.completed_slices == 1
            assert progress.failed_slices == 1

            history = await handle.fetch_history()
            replay_res = await replay_workflow_history_json(
                workflows=(MdmHesExtractWorkflow, HesVendorExtractChildWorkflow),
                workflow_id="mdm-extract:corr-stream-1",
                history_json=history.to_json(),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
            assert replay_res.is_ok

            # Also verify deterministic Replayer pass on child workflow histories
            lg_history = await lg_child.fetch_history()
            lg_replay = await replay_workflow_history_json(
                workflows=(HesVendorExtractChildWorkflow,),
                workflow_id="corr-stream-1:hes:landis_gyr",
                history_json=lg_history.to_json(),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
            assert lg_replay.is_ok


@pytest.mark.narrow_integration
async def test_mdm_hes_extract_workflow_survives_single_slice_delivery_failure() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _binding("M-LG-1", HesVendor.LANDIS_GYR, "lg-east"),
            _binding("M-LG-2", HesVendor.LANDIS_GYR, "lg-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    silver_bytes = b"PAR1-silver-batch-bytes"
    silver_sha = hashlib.sha256(silver_bytes).hexdigest()
    storage = InMemoryObjectStorage(
        {
            "silver/ami/good.parquet": silver_bytes,
            "silver/ami/bad.parquet": silver_bytes,
        }
    )
    mdm_egress = FakeMdmEgress(fail_batch_ids={"ig_bat_bad"})
    mdm_acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg,)),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        client = env.client
        cmd_worker = build_default_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        bulk_worker = build_batch_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_worker = build_egress_worker(
            client=client,
            connection_slug=HesVendor.LANDIS_GYR.value,
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with cmd_worker, bulk_worker, lg_worker:
            handle = await client.start_workflow(
                MdmHesExtractWorkflow.run,
                MdmExtractWorkflowInput(
                    correlation_id="corr-slice-resilience",
                    requested_by_system="oracle_mdm",
                    range_start_iso="2026-06-01T00:00:00+00:00",
                    range_end_iso="2026-06-02T00:00:00+00:00",
                    meter_serials=["M-LG-1", "M-LG-2"],
                    delivery_mode=DeliveryMode.STREAMING.value,
                    sla_timeout_seconds=3600,
                ),
                id="mdm-extract:corr-slice-resilience",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )

            for _ in range(50):
                if len(hes_lg.dispatched) == 2:
                    break
                await asyncio.sleep(0.05)

            lg_child = client.get_workflow_handle("corr-slice-resilience:hes:landis_gyr")
            # Signal failing slice FIRST and wait briefly before signaling slice 2 to verify
            # slice 1's delivery failure does NOT double-count and abort slice 2 prematurely!
            await lg_child.signal(
                HesVendorExtractChildWorkflow.slice_batch_ready,
                SliceBatchReadySignal(
                    slice_id=hes_lg.dispatched[0].slice_id,
                    batch_id="ig_bat_bad",
                    silver_uri="silver/ami/bad.parquet",
                    record_count=50,
                    payload_sha256=silver_sha,
                    hes_vendor="landis_gyr",
                ),
            )
            await asyncio.sleep(0.2)
            await lg_child.signal(
                HesVendorExtractChildWorkflow.slice_batch_ready,
                SliceBatchReadySignal(
                    slice_id=hes_lg.dispatched[1].slice_id,
                    batch_id="ig_bat_good",
                    silver_uri="silver/ami/good.parquet",
                    record_count=50,
                    payload_sha256=silver_sha,
                    hes_vendor="landis_gyr",
                ),
            )
            summary = await handle.result()
            assert summary.status == ExtractionJobStatus.PARTIAL_SLA.value
            assert summary.completed_slices == 1
            assert summary.failed_slices == 1
            assert summary.timed_out_slices == 0
            assert len(mdm_egress.deliveries) == 1


@pytest.mark.narrow_integration
async def test_mdm_hes_extract_workflow_consolidated_delivers_at_parent() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _binding("M-LG-1", HesVendor.LANDIS_GYR, "lg-east"),
            _binding("M-IT-1", HesVendor.ITRON, "itron-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    hes_it = FakeHesConnector("itron")
    silver_lg = b"PAR1-lg-bytes"
    silver_it = b"PAR1-it-bytes"
    storage = InMemoryObjectStorage(
        {
            "silver/ami/lg.parquet": silver_lg,
            "silver/ami/it.parquet": silver_it,
        }
    )
    mdm_egress = FakeMdmEgress()
    mdm_acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg, hes_it)),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        client = env.client
        cmd_worker = build_default_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        bulk_worker = build_batch_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_worker = build_egress_worker(
            client=client,
            connection_slug=HesVendor.LANDIS_GYR.value,
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        it_worker = build_egress_worker(
            client=client,
            connection_slug=HesVendor.ITRON.value,
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with cmd_worker, bulk_worker, lg_worker, it_worker:
            handle = await client.start_workflow(
                MdmHesExtractWorkflow.run,
                MdmExtractWorkflowInput(
                    correlation_id="corr-consol-1",
                    requested_by_system="oracle_mdm",
                    range_start_iso="2026-06-01T00:00:00+00:00",
                    range_end_iso="2026-06-02T00:00:00+00:00",
                    meter_serials=["M-LG-1", "M-IT-1"],
                    delivery_mode=DeliveryMode.CONSOLIDATED.value,
                    partial_sla_policy=PartialSlaPolicy.FAIL_ON_PARTIAL.value,
                    sla_timeout_seconds=3600,
                ),
                id="mdm-extract:corr-consol-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )

            for _ in range(50):
                if len(hes_lg.dispatched) == 1 and len(hes_it.dispatched) == 1:
                    break
                await asyncio.sleep(0.05)

            lg_child = client.get_workflow_handle("corr-consol-1:hes:landis_gyr")
            it_child = client.get_workflow_handle("corr-consol-1:hes:itron")

            await lg_child.signal(
                HesVendorExtractChildWorkflow.slice_batch_ready,
                SliceBatchReadySignal(
                    slice_id=hes_lg.dispatched[0].slice_id,
                    batch_id="ig_bat_c_lg",
                    silver_uri="silver/ami/lg.parquet",
                    record_count=100,
                    payload_sha256=hashlib.sha256(silver_lg).hexdigest(),
                    hes_vendor="landis_gyr",
                ),
            )
            # In CONSOLIDATED mode, parent has NOT delivered yet while itron is still pending!
            assert mdm_egress.deliveries == []

            await it_child.signal(
                HesVendorExtractChildWorkflow.slice_batch_ready,
                SliceBatchReadySignal(
                    slice_id=hes_it.dispatched[0].slice_id,
                    batch_id="ig_bat_c_it",
                    silver_uri="silver/ami/it.parquet",
                    record_count=200,
                    payload_sha256=hashlib.sha256(silver_it).hexdigest(),
                    hes_vendor="itron",
                ),
            )
            summary = await handle.result()
            assert summary.status == ExtractionJobStatus.COMPLETED.value
            assert summary.completed_slices == 2
            assert len(mdm_egress.deliveries) == 2


@pytest.mark.narrow_integration
async def test_mdm_hes_extract_workflow_consolidated_sla_timeout() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [_binding("M-LG-2", HesVendor.LANDIS_GYR, "lg-east")]
    )
    job_repo = InMemoryExtractionJobRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    mdm_acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg,)),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        client = env.client
        cmd_worker = build_default_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_worker = build_egress_worker(
            client=client,
            connection_slug=HesVendor.LANDIS_GYR.value,
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with cmd_worker, lg_worker:
            summary = await client.execute_workflow(
                MdmHesExtractWorkflow.run,
                MdmExtractWorkflowInput(
                    correlation_id="corr-timeout-1",
                    requested_by_system="oracle_mdm",
                    range_start_iso="2026-06-01T00:00:00+00:00",
                    range_end_iso="2026-06-02T00:00:00+00:00",
                    meter_serials=["M-LG-2"],
                    delivery_mode=DeliveryMode.CONSOLIDATED.value,
                    sla_timeout_seconds=60,
                ),
                id="mdm-extract:corr-timeout-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert summary.status == ExtractionJobStatus.FAILED.value
            assert summary.timed_out_slices == 1
            assert (
                job_repo.slices[hes_lg.dispatched[0].slice_id].status
                is ExtractionSliceStatus.FAILED
            )


@pytest.mark.narrow_integration
async def test_mdm_hes_extract_workflow_routes_multi_mdm_cell_by_requested_system() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [_binding("M-LG-IEE-1", HesVendor.LANDIS_GYR, "lg-east")]
    )
    job_repo = InMemoryExtractionJobRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    silver_bytes = b"PAR1-itron-ee-streaming"
    silver_sha = hashlib.sha256(silver_bytes).hexdigest()
    storage = InMemoryObjectStorage({"silver/ami/iee.parquet": silver_bytes})
    oracle_mdm = FakeMdmEgress("oracle_mdm")
    itron_ee = FakeMdmEgress("itron_ee")
    mdm_acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg,)),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((oracle_mdm, itron_ee)),
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        client = env.client
        cmd_worker = build_default_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        bulk_worker = build_batch_worker(
            client=client,
            activity_handlers=(mdm_acts,),
            workflow_catalog=_MDM_WORKFLOW_CATALOG,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        lg_worker = build_egress_worker(
            client=client,
            connection_slug=HesVendor.LANDIS_GYR.value,
            activity_handlers=(mdm_acts,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with cmd_worker, bulk_worker, lg_worker:
            handle = await client.start_workflow(
                MdmHesExtractWorkflow.run,
                MdmExtractWorkflowInput(
                    correlation_id="corr-multi-mdm-1",
                    requested_by_system="itron_ee",
                    range_start_iso="2026-06-01T00:00:00+00:00",
                    range_end_iso="2026-06-02T00:00:00+00:00",
                    meter_serials=["M-LG-IEE-1"],
                    delivery_mode=DeliveryMode.STREAMING.value,
                    sla_timeout_seconds=3600,
                ),
                id="mdm-extract:corr-multi-mdm-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )

            for _ in range(50):
                if len(hes_lg.dispatched) == 1:
                    break
                await asyncio.sleep(0.05)

            lg_child = client.get_workflow_handle("corr-multi-mdm-1:hes:landis_gyr")
            await lg_child.signal(
                HesVendorExtractChildWorkflow.slice_batch_ready,
                SliceBatchReadySignal(
                    slice_id=hes_lg.dispatched[0].slice_id,
                    batch_id="ig_bat_iee_stream",
                    silver_uri="silver/ami/iee.parquet",
                    record_count=48,
                    payload_sha256=silver_sha,
                    hes_vendor="landis_gyr",
                ),
            )

            summary = await handle.result()
            assert summary.status == ExtractionJobStatus.COMPLETED.value
            assert summary.completed_slices == 1
            assert len(itron_ee.deliveries) == 1
            assert oracle_mdm.deliveries == []
