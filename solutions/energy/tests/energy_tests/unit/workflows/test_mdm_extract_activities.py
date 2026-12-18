"""Unit tests for MdmExtractActivities and activity DomainError-to-ApplicationError mapping."""

from __future__ import annotations

import hashlib
import json
from datetime import timedelta

import pytest
from temporalio.exceptions import ApplicationError

from energy.entities.models import (
    ExtractionSliceStatus,
    HesVendor,
    MeterHesBinding,
)
from energy.workflows.activities import MdmExtractActivities
from energy.workflows.activities._errors import raise_for_domain_error
from energy.workflows.contracts import (
    ConsolidatedDeliverRequestDto,
    DispatchSliceRequestDto,
    FinalizeExtractJobRequestDto,
    MdmExtractWorkflowInput,
    SliceBatchReadySignal,
    SliceDeliverRequestDto,
)
from energy.workflows.gateways.enterprise import MdmEgressRegistry
from energy.workflows.gateways.hes import HesConnectorRegistry
from seedwork import PayloadTooLargeError, RateLimitedError, TransientError, ValidationError

from ._fakes import (
    FakeHesConnector,
    FakeMdmEgress,
    InMemoryExtractionJobRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
)


def _make_binding(serial: str, vendor: HesVendor, endpoint: str) -> MeterHesBinding:
    return MeterHesBinding.create(
        meter_serial=serial,
        hes_vendor=vendor.value,
        hes_endpoint_key=endpoint,
        hes_device_id=f"dev-{serial}",
    ).unwrap()


@pytest.mark.unit
def test_raise_for_domain_error_honors_typed_retry_metadata() -> None:
    with pytest.raises(ApplicationError) as rl_exc:
        raise_for_domain_error(
            RateLimitedError(
                code="OMS_HTTP_ERROR",
                message="Too many requests",
                retry_after_seconds=15.5,
            )
        )
    assert not rl_exc.value.non_retryable
    assert rl_exc.value.next_retry_delay == timedelta(seconds=15.5)

    with pytest.raises(ApplicationError) as non_retry_exc:
        raise_for_domain_error(
            ValidationError(
                code="OMS_HTTP_ERROR",
                message="HTTP 400 Bad Request",
                remediation_hint="Fix payload schema",
            )
        )
    assert non_retry_exc.value.non_retryable
    assert "Fix payload schema" in str(non_retry_exc.value)

    with pytest.raises(ApplicationError) as payload_exc:
        raise_for_domain_error(
            PayloadTooLargeError(code="TEMPORAL_PAYLOAD_TOO_LARGE", message="Over 2MB")
        )
    assert payload_exc.value.non_retryable

    with pytest.raises(ApplicationError) as retry_exc:
        raise_for_domain_error(TransientError(code="UPSTREAM_TIMEOUT", message="Timed out"))
    assert not retry_exc.value.non_retryable


@pytest.mark.unit
async def test_mdm_extract_activities_plan_is_idempotent_on_retry() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _make_binding("M-1", HesVendor.LANDIS_GYR, "lg-east"),
            _make_binding("M-2", HesVendor.ITRON, "itron-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    storage = InMemoryObjectStorage(
        {"manifests/input/corr-idem.json": json.dumps(["M-1", "M-2", "M-UNMAPPED"]).encode("utf-8")}
    )
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
    )
    cmd = MdmExtractWorkflowInput(
        correlation_id="corr-idem",
        requested_by_system="oracle_mdm",
        range_start_iso="2026-06-01T00:00:00+00:00",
        range_end_iso="2026-06-02T00:00:00+00:00",
        meter_serials_uri="manifests/input/corr-idem.json",
    )

    first_plan = await acts.resolve_and_plan_hes_slices(cmd)
    second_plan = await acts.resolve_and_plan_hes_slices(cmd)

    assert first_plan.job_id == second_plan.job_id
    assert len(job_repo.jobs) == 1
    assert len(job_repo.slices) == 2
    assert second_plan.unmapped_meter_count == 1
    assert second_plan.unmapped_meter_serials_uri is not None
    assert binding_repo.batch_lookup_calls == 1


@pytest.mark.unit
async def test_mdm_extract_finalize_marks_failed_slices_in_repository() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [_make_binding("M-1", HesVendor.LANDIS_GYR, "lg-east")]
    )
    job_repo = InMemoryExtractionJobRepo()
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-fin-fail",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1"],
        )
    )
    slice_id = plan.vendor_groups[0].slices[0].slice_id
    await acts.finalize_extraction_job(
        FinalizeExtractJobRequestDto(
            job_id=plan.job_id,
            correlation_id="corr-fin-fail",
            total_slices=1,
            completed_slices=0,
            failed_slices=0,
            timed_out_slices=1,
            failed_slice_ids=[slice_id],
        )
    )
    assert job_repo.slices[slice_id].status is ExtractionSliceStatus.FAILED


@pytest.mark.unit
async def test_mdm_extract_activities_reject_invalid_range() -> None:
    acts = MdmExtractActivities(
        hes_binding_repo=InMemoryMeterHesBindingRepo(),
        extraction_job_repo=InMemoryExtractionJobRepo(),
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.resolve_and_plan_hes_slices(
            MdmExtractWorkflowInput(
                correlation_id="corr-bad",
                requested_by_system="oracle_mdm",
                range_start_iso="2026-06-02T00:00:00+00:00",
                range_end_iso="2026-06-01T00:00:00+00:00",
                meter_serials=["M1"],
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "INVALID_TIME_RANGE"


@pytest.mark.unit
async def test_mdm_extract_activities_consolidated_isolates_rejected_batch() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _make_binding("M-1", HesVendor.LANDIS_GYR, "lg-east"),
            _make_binding("M-2", HesVendor.ITRON, "itron-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    hes_it = FakeHesConnector("itron")
    silver = b"PAR1-consolidated"
    sha = hashlib.sha256(silver).hexdigest()
    storage = InMemoryObjectStorage({"silver/good.parquet": silver, "silver/bad.parquet": silver})
    mdm_egress = FakeMdmEgress(fail_batch_ids={"ig_bat_bad"})
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg, hes_it)),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-unit-disp",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1", "M-2"],
        )
    )
    slices = [slc for g in plan.vendor_groups for slc in g.slices]
    for slc in slices:
        disp = await acts.dispatch_hes_extract_slice(
            DispatchSliceRequestDto(correlation_id="corr-unit-disp", slice=slc)
        )
        assert disp.slice_id == slc.slice_id

    # Consolidated delivery isolates non-retryable rejection on batch 2 without failing batch 1
    results = await acts.deliver_consolidated_batches_to_mdm(
        ConsolidatedDeliverRequestDto(
            correlation_id="corr-unit-disp",
            requested_by_system="oracle_mdm",
            job_id=plan.job_id,
            batches=[
                SliceBatchReadySignal(
                    slice_id=slices[0].slice_id,
                    batch_id="ig_bat_good",
                    silver_uri="silver/good.parquet",
                    record_count=10,
                    payload_sha256=sha,
                    hes_vendor=slices[0].hes_vendor,
                ),
                SliceBatchReadySignal(
                    slice_id=slices[1].slice_id,
                    batch_id="ig_bat_bad",
                    silver_uri="silver/bad.parquet",
                    record_count=10,
                    payload_sha256=sha,
                    hes_vendor=slices[1].hes_vendor,
                ),
            ],
        )
    )
    assert [r.delivered for r in results] == [True, False]
    assert job_repo.slices[slices[0].slice_id].status is ExtractionSliceStatus.DELIVERED


@pytest.mark.unit
def test_mdm_extract_input_rejects_invalid_delivery_mode() -> None:
    with pytest.raises(ValueError, match="delivery_mode"):
        MdmExtractWorkflowInput(
            correlation_id="corr-bad-mode",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M1"],
            delivery_mode="BOGUS",
        )
    with pytest.raises(ValueError, match="partial_sla_policy"):
        MdmExtractWorkflowInput(
            correlation_id="corr-bad-policy",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M1"],
            partial_sla_policy="BOGUS",
        )


@pytest.mark.unit
async def test_mdm_extract_activities_reject_unregistered_mdm_system_at_plan_time() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [_make_binding("M-1", HesVendor.LANDIS_GYR, "lg-east")]
    )
    job_repo = InMemoryExtractionJobRepo()
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress("oracle_mdm"),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.resolve_and_plan_hes_slices(
            MdmExtractWorkflowInput(
                correlation_id="corr-unknown-mdm",
                requested_by_system="sap_isu",
                range_start_iso="2026-06-01T00:00:00+00:00",
                range_end_iso="2026-06-02T00:00:00+00:00",
                meter_serials=["M-1"],
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "UNSUPPORTED_MDM_SYSTEM"
    assert "[Remediation:" in str(exc.value)
    assert binding_repo.batch_lookup_calls == 0
    assert job_repo.jobs == {}


@pytest.mark.unit
async def test_mdm_extract_activities_routes_silver_delivery_to_requested_mdm() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [_make_binding("M-1", HesVendor.ITRON, "itron-west")]
    )
    job_repo = InMemoryExtractionJobRepo()
    silver = b"PAR1-itron-ee-batch"
    sha = hashlib.sha256(silver).hexdigest()
    storage = InMemoryObjectStorage({"silver/iee.parquet": silver})
    oracle_mdm = FakeMdmEgress("oracle_mdm")
    itron_ee = FakeMdmEgress("itron_ee")
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((oracle_mdm, itron_ee)),
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-iee-1",
            requested_by_system="itron_ee",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1"],
        )
    )
    slice_id = plan.vendor_groups[0].slices[0].slice_id
    res = await acts.deliver_silver_slice_to_mdm(
        SliceDeliverRequestDto(
            correlation_id="corr-iee-1",
            requested_by_system="itron_ee",
            slice_id=slice_id,
            batch_id="ig_bat_iee_1",
            silver_uri="silver/iee.parquet",
            record_count=24,
            payload_sha256=sha,
            hes_vendor="itron",
        )
    )
    assert res.delivered is True
    assert len(itron_ee.deliveries) == 1
    assert itron_ee.deliveries[0][0].startswith("mdm:extract:itron_ee:")
    assert oracle_mdm.deliveries == []


@pytest.mark.unit
async def test_mdm_extract_activities_supports_least_privilege_allowed_mdm_systems() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [_make_binding("M-1", HesVendor.LANDIS_GYR, "lg-east")]
    )
    job_repo = InMemoryExtractionJobRepo()
    # default-tier pod mounts zero MDM egress credentials; validates against allowlist only.
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry(),
        allowed_mdm_systems=("oracle_mdm",),
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-lp-1",
            requested_by_system="ORACLE_MDM",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1"],
        )
    )
    assert len(plan.vendor_groups) == 1

    with pytest.raises(ApplicationError) as exc:
        await acts.resolve_and_plan_hes_slices(
            MdmExtractWorkflowInput(
                correlation_id="corr-lp-2",
                requested_by_system="itron_ee",
                range_start_iso="2026-06-01T00:00:00+00:00",
                range_end_iso="2026-06-02T00:00:00+00:00",
                meter_serials=["M-1"],
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "UNSUPPORTED_MDM_SYSTEM"
    assert "[Remediation:" in str(exc.value)


@pytest.mark.unit
async def test_mdm_extract_activities_reject_changed_mdm_system_on_retry() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [_make_binding("M-1", HesVendor.LANDIS_GYR, "lg-east")]
    )
    job_repo = InMemoryExtractionJobRepo()
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress("oracle_mdm"), FakeMdmEgress("itron_ee"))),
    )
    await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-immutable-mdm",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1"],
        )
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.resolve_and_plan_hes_slices(
            MdmExtractWorkflowInput(
                correlation_id="corr-immutable-mdm",
                requested_by_system="itron_ee",
                range_start_iso="2026-06-01T00:00:00+00:00",
                range_end_iso="2026-06-02T00:00:00+00:00",
                meter_serials=["M-1"],
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "IMMUTABLE_EXTRACTION_JOB_FIELD"


@pytest.mark.unit
async def test_mdm_extract_consolidated_delivery_fails_fast_for_unknown_mdm() -> None:
    acts = MdmExtractActivities(
        hes_binding_repo=InMemoryMeterHesBindingRepo(),
        extraction_job_repo=InMemoryExtractionJobRepo(),
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress("oracle_mdm"),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.deliver_consolidated_batches_to_mdm(
            ConsolidatedDeliverRequestDto(
                correlation_id="corr-consol-bad-mdm",
                requested_by_system="sap_isu",
                job_id="ig_job_1",
                batches=[],
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "UNSUPPORTED_MDM_SYSTEM"
    assert "[Remediation:" in str(exc.value)


@pytest.mark.unit
def test_mdm_extract_activities_reject_invalid_allowed_mdm_systems_config() -> None:
    with pytest.raises(TypeError, match="bare str"):
        MdmExtractActivities(
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            extraction_job_repo=InMemoryExtractionJobRepo(),
            hes_registry=HesConnectorRegistry(),
            object_storage=InMemoryObjectStorage(),
            mdm_registry=MdmEgressRegistry(),
            allowed_mdm_systems="oracle_mdm",
        )
    with pytest.raises(ValueError, match="at least one non-blank"):
        MdmExtractActivities(
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            extraction_job_repo=InMemoryExtractionJobRepo(),
            hes_registry=HesConnectorRegistry(),
            object_storage=InMemoryObjectStorage(),
            mdm_registry=MdmEgressRegistry(),
            allowed_mdm_systems=("   ",),
        )
