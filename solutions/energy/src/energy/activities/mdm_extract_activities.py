"""Dependency-injected Temporal activities for MDM Multi-HES Historical Interval Extraction."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta

import structlog
from temporalio import activity
from temporalio.exceptions import ApplicationError

from ami import ObjectStoragePort
from canonical import (
    DeliveryMode,
    ExtractionJob,
    ExtractionJobRepositoryPort,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    HesVendor,
    IdPrefix,
    MeterAssetRepositoryPort,
)
from connectors.enterprise import MdmEgressRegistry
from connectors.hes import HesConnectorRegistry
from connectors.ports import (
    BatchDeliveryMetadata,
    HesSliceDispatchSpec,
)
from energy.activities._errors import raise_for_domain_error
from energy.contracts import (
    ConsolidatedDeliverRequestDto,
    DispatchSliceRequestDto,
    DispatchSliceResultDto,
    FinalizeExtractJobRequestDto,
    MdmExtractWorkflowInput,
    MultiHesSlicePlanDto,
    PlannedSliceDto,
    SliceDeliverRequestDto,
    SliceDeliverResultDto,
    VendorSliceGroupDto,
    resolve_extraction_job_status,
)
from seedwork import ConflictError, NotFoundError, generate_id
from temporal import (
    ActivityQueueTarget,
    activity_tier,
    raise_temporal_non_retryable_error,
    validate_temporal_payload_size,
)

logger = structlog.get_logger(__name__)

_ASSET_LOOKUP_CHUNK_SIZE = 1000


def _parse_aware_iso_utc(raw: str, *, field_name: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        raise_temporal_non_retryable_error(
            code="INVALID_TIMESTAMP",
            message=f"{field_name} is not a valid ISO-8601 timestamp: '{raw}'.",
        )
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise_temporal_non_retryable_error(
            code="NAIVE_TIMESTAMP",
            message=f"{field_name} must be timezone-aware UTC.",
        )
    return parsed.astimezone(UTC)


def _split_time_windows(
    start_utc: datetime, end_utc: datetime, *, window_hours: int
) -> list[tuple[datetime, datetime]]:
    step = timedelta(hours=max(1, window_hours))
    windows: list[tuple[datetime, datetime]] = []
    cursor = start_utc
    while cursor < end_utc:
        nxt = min(cursor + step, end_utc)
        windows.append((cursor, nxt))
        cursor = nxt
    return windows


def _manifest_uri_for(job_id: str, hes_vendor: str, hes_endpoint_key: str) -> str:
    safe_ep = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in hes_endpoint_key)
    ep_hash = hashlib.sha256(hes_endpoint_key.encode("utf-8")).hexdigest()[:8]
    return f"audit/mdm_extract_manifests/{job_id}/{hes_vendor}/{safe_ep}_{ep_hash}.json"


def _mdm_delivery_idempotency_key(
    requested_by_system: str,
    correlation_id: str,
    slice_id: str,
    batch_id: str,
) -> str:
    clean_system = requested_by_system.strip().lower()
    raw = f"mdm:extract:{clean_system}:{correlation_id}:{slice_id}:{batch_id}"
    if len(raw) <= 256:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]
    return f"mdm:extract:{clean_system[:32]}:{slice_id[:64]}:{batch_id[:64]}:{digest}"


def _unmapped_uri_for(job_id: str) -> str:
    return f"audit/mdm_extract_manifests/{job_id}/unmapped_serials.json"


def _parse_serial_list_bytes(raw: bytes) -> list[str]:
    try:
        decoded = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise_temporal_non_retryable_error(
            code="INVALID_METER_MANIFEST",
            message=f"Meter serial manifest is not valid UTF-8 JSON: {exc}",
        )
    if not isinstance(decoded, list) or not all(isinstance(x, str) for x in decoded):
        raise_temporal_non_retryable_error(
            code="INVALID_METER_MANIFEST",
            message="Meter serial manifest must be a JSON array of strings.",
        )
    return [x.strip() for x in decoded if x.strip()]


class MdmExtractActivities:
    """Hexagonal activity adapter set for Flow 1 (Claim-Check-safe, retry-idempotent)."""

    def __init__(
        self,
        *,
        meter_asset_repo: MeterAssetRepositoryPort,
        extraction_job_repo: ExtractionJobRepositoryPort,
        hes_registry: HesConnectorRegistry,
        object_storage: ObjectStoragePort,
        mdm_registry: MdmEgressRegistry,
        allowed_mdm_systems: Sequence[str] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._meter_asset_repo = meter_asset_repo
        self._extraction_job_repo = extraction_job_repo
        self._hes_registry = hes_registry
        self._object_storage = object_storage
        self._mdm_registry = mdm_registry
        self._allowed_mdm_systems: frozenset[str] | None = None
        if allowed_mdm_systems is not None:
            if isinstance(allowed_mdm_systems, str):
                raise TypeError(
                    "allowed_mdm_systems must be a sequence of MDM system names, not a bare str."
                )
            normalized = frozenset(s.strip().lower() for s in allowed_mdm_systems if s.strip())
            if not normalized:
                raise ValueError("allowed_mdm_systems must contain at least one non-blank name.")
            self._allowed_mdm_systems = normalized
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    def _validate_planned_mdm_system(self, requested_by_system: str) -> None:
        if self._allowed_mdm_systems is not None:
            if requested_by_system not in self._allowed_mdm_systems:
                raise_for_domain_error(
                    NotFoundError(
                        code="UNSUPPORTED_MDM_SYSTEM",
                        message=(
                            f"MDM system '{requested_by_system}' is not in the configured "
                            "allowed_mdm_systems allowlist."
                        ),
                        remediation_hint=(
                            "Add the MDM system to allowed_mdm_systems on the default tier worker "
                            "and register its MdmEgressPort adapter in MdmEgressRegistry on batch."
                        ),
                    )
                )
            return
        mdm_check = self._mdm_registry.resolve(requested_by_system)
        if mdm_check.is_err:
            raise_for_domain_error(mdm_check.unwrap_err())

    async def _load_input_serials(self, cmd: MdmExtractWorkflowInput) -> list[str]:
        if cmd.meter_serials_uri and cmd.meter_serials_uri.strip():
            blob_res = await self._object_storage.get_bytes(cmd.meter_serials_uri.strip())
            if blob_res.is_err:
                raise_for_domain_error(blob_res.unwrap_err())
            raw_serials = _parse_serial_list_bytes(blob_res.unwrap())
        else:
            raw_serials = list(cmd.meter_serials)
        # Deduplicate while preserving deterministic sorted order.
        return sorted({s.strip() for s in raw_serials if s and s.strip()})

    async def _persist_endpoint_manifests(
        self,
        *,
        job_id: str,
        grouped_serials: dict[tuple[str, str], list[str]],
        unmapped: list[str],
    ) -> tuple[dict[tuple[str, str], str], str | None]:
        endpoint_uris: dict[tuple[str, str], str] = {}
        for (hes_vendor, hes_endpoint_key), serials in sorted(grouped_serials.items()):
            uri = _manifest_uri_for(job_id, hes_vendor, hes_endpoint_key)
            payload = json.dumps(sorted(serials), separators=(",", ":")).encode("utf-8")
            put_res = await self._object_storage.put_bytes(
                uri, payload, content_type="application/json"
            )
            if put_res.is_err:
                raise_for_domain_error(put_res.unwrap_err())
            endpoint_uris[(hes_vendor, hes_endpoint_key)] = uri

        unmapped_uri: str | None = None
        if unmapped:
            unmapped_uri = _unmapped_uri_for(job_id)
            unmapped_bytes = json.dumps(sorted(unmapped), separators=(",", ":")).encode("utf-8")
            put_unmapped = await self._object_storage.put_bytes(
                unmapped_uri, unmapped_bytes, content_type="application/json"
            )
            if put_unmapped.is_err:
                raise_for_domain_error(put_unmapped.unwrap_err())
        return (endpoint_uris, unmapped_uri)

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.resolve_and_plan_hes_slices")
    async def resolve_and_plan_hes_slices(
        self, cmd: MdmExtractWorkflowInput
    ) -> MultiHesSlicePlanDto:
        """Idempotently plan SCD-2 HES slices using Claim-Check meter manifests (2 MiB safe)."""
        clean_corr = cmd.correlation_id.strip()
        requested_by_system = cmd.requested_by_system.strip().lower()
        self._validate_planned_mdm_system(requested_by_system)

        range_start_utc = _parse_aware_iso_utc(cmd.range_start_iso, field_name="range_start_iso")
        range_end_utc = _parse_aware_iso_utc(cmd.range_end_iso, field_name="range_end_iso")
        if range_end_utc <= range_start_utc:
            raise_temporal_non_retryable_error(
                code="INVALID_TIME_RANGE",
                message="range_end_iso must be strictly greater than range_start_iso.",
            )

        try:
            delivery_mode = DeliveryMode(cmd.delivery_mode)
        except ValueError:
            raise_temporal_non_retryable_error(
                code="INVALID_DELIVERY_MODE",
                message=f"Unsupported delivery_mode '{cmd.delivery_mode}'.",
            )

        workflow_id = (
            (activity.info().workflow_id or f"mdm-extract:{clean_corr}")
            if activity.in_activity()
            else f"mdm-extract:{clean_corr}"
        )

        # Idempotent retry recovery: if Temporal retries after save_job succeeded, reuse same job_id/slices!
        existing_job = await self._extraction_job_repo.get_job_by_correlation_id(clean_corr)
        if existing_job is not None:
            if existing_job.temporal_workflow_id != workflow_id:
                raise_temporal_non_retryable_error(
                    code="DUPLICATE_EXTRACTION_JOB",
                    message=(
                        f"ExtractionJob correlation_id='{clean_corr}' is already owned by "
                        f"workflow '{existing_job.temporal_workflow_id}'."
                    ),
                )
            if existing_job.requested_by_system.strip().lower() != requested_by_system:
                raise_temporal_non_retryable_error(
                    code="IMMUTABLE_EXTRACTION_JOB_FIELD",
                    message=(
                        f"ExtractionJob correlation_id='{clean_corr}' is bound to MDM system "
                        f"'{existing_job.requested_by_system}', not '{requested_by_system}'."
                    ),
                )
            existing_slices = await self._extraction_job_repo.list_slices_by_job_id(existing_job.id)
            if existing_slices or existing_job.total_slices == 0:
                vendor_map: dict[str, list[PlannedSliceDto]] = defaultdict(list)
                for slc in existing_slices:
                    vendor_map[slc.hes_vendor].append(
                        PlannedSliceDto(
                            slice_id=slc.id,
                            job_id=slc.job_id,
                            hes_vendor=slc.hes_vendor,
                            hes_endpoint_key=slc.hes_endpoint_key,
                            slice_start_iso=slc.slice_start_utc.isoformat(),
                            slice_end_iso=slc.slice_end_utc.isoformat(),
                            meter_serials_uri=_manifest_uri_for(
                                slc.job_id, slc.hes_vendor, slc.hes_endpoint_key
                            ),
                            meter_count=slc.meter_count,
                        )
                    )
                unmapped_count = 0
                candidate_unmapped_uri = _unmapped_uri_for(existing_job.id)
                exists_res = await self._object_storage.exists(candidate_unmapped_uri)
                if exists_res.is_err:
                    raise_for_domain_error(exists_res.unwrap_err())
                unmapped_uri: str | None = None
                if exists_res.unwrap():
                    unmapped_uri = candidate_unmapped_uri
                    unmapped_blob = await self._object_storage.get_bytes(candidate_unmapped_uri)
                    if unmapped_blob.is_err:
                        raise_for_domain_error(unmapped_blob.unwrap_err())
                    unmapped_count = len(_parse_serial_list_bytes(unmapped_blob.unwrap()))
                return MultiHesSlicePlanDto(
                    job_id=existing_job.id,
                    correlation_id=clean_corr,
                    vendor_groups=[
                        VendorSliceGroupDto(hes_vendor=v, slices=s)
                        for v, s in sorted(vendor_map.items())
                    ],
                    unmapped_meter_count=unmapped_count,
                    unmapped_meter_serials_uri=unmapped_uri,
                )

        all_serials = await self._load_input_serials(cmd)
        grouped_serials: dict[tuple[str, str], list[str]] = defaultdict(list)
        unmapped: list[str] = []

        for offset in range(0, len(all_serials), _ASSET_LOOKUP_CHUNK_SIZE):
            chunk = all_serials[offset : offset + _ASSET_LOOKUP_CHUNK_SIZE]
            if activity.in_activity():
                activity.heartbeat(f"resolved:{offset}/{len(all_serials)}")
            found_assets = await self._meter_asset_repo.get_current_by_serials(chunk)
            for serial in chunk:
                asset = found_assets.get(serial)
                if asset is None:
                    unmapped.append(serial)
                    continue
                vendor_key = (
                    (
                        asset.hes_vendor.value
                        if isinstance(asset.hes_vendor, HesVendor)
                        else str(asset.hes_vendor)
                    )
                    .strip()
                    .lower()
                )
                grouped_serials[(vendor_key, asset.hes_endpoint_key.strip())].append(serial)

        windows = _split_time_windows(
            range_start_utc, range_end_utc, window_hours=cmd.slice_window_hours
        )
        job_id = (
            existing_job.id if existing_job is not None else generate_id(IdPrefix.EXTRACTION_JOB)
        )
        endpoint_uris, unmapped_uri = await self._persist_endpoint_manifests(
            job_id=job_id,
            grouped_serials=grouped_serials,
            unmapped=unmapped,
        )

        vendor_slices_map: dict[str, list[PlannedSliceDto]] = defaultdict(list)
        domain_slices: list[ExtractionSlice] = []

        for (hes_vendor, hes_endpoint_key), serials in sorted(grouped_serials.items()):
            manifest_uri = endpoint_uris[(hes_vendor, hes_endpoint_key)]
            meter_count = len(serials)
            for win_start, win_end in windows:
                slice_id = generate_id(IdPrefix.EXTRACTION_SLICE)
                vendor_slices_map[hes_vendor].append(
                    PlannedSliceDto(
                        slice_id=slice_id,
                        job_id=job_id,
                        hes_vendor=hes_vendor,
                        hes_endpoint_key=hes_endpoint_key,
                        slice_start_iso=win_start.isoformat(),
                        slice_end_iso=win_end.isoformat(),
                        meter_serials_uri=manifest_uri,
                        meter_count=meter_count,
                    )
                )
                domain_slices.append(
                    ExtractionSlice(
                        id=slice_id,
                        job_id=job_id,
                        hes_vendor=hes_vendor,
                        hes_endpoint_key=hes_endpoint_key,
                        slice_start_utc=win_start,
                        slice_end_utc=win_end,
                        meter_count=meter_count,
                        status=ExtractionSliceStatus.PENDING,
                    )
                )

        vendor_groups = [
            VendorSliceGroupDto(hes_vendor=vendor, slices=slices)
            for vendor, slices in sorted(vendor_slices_map.items())
        ]
        plan = MultiHesSlicePlanDto(
            job_id=job_id,
            correlation_id=clean_corr,
            vendor_groups=vendor_groups,
            unmapped_meter_count=len(unmapped),
            unmapped_meter_serials_uri=unmapped_uri,
        )

        # Validate Temporal Claim-Check ceiling BEFORE writing to PostgreSQL.
        size_res = validate_temporal_payload_size(plan)
        if size_res.is_err:
            raise_for_domain_error(size_res.unwrap_err())

        if existing_job is None:
            job = ExtractionJob(
                id=job_id,
                correlation_id=clean_corr,
                temporal_workflow_id=workflow_id,
                requested_by_system=requested_by_system,
                range_start_utc=range_start_utc,
                range_end_utc=range_end_utc,
                delivery_mode=delivery_mode,
                total_slices=len(domain_slices),
                completed_slices=0,
                failed_slices=0,
                status=ExtractionJobStatus.RUNNING,
                created_at_utc=self._clock(),
            )
            save_job_res = await self._extraction_job_repo.save_job(job)
            if save_job_res.is_err:
                raise_for_domain_error(save_job_res.unwrap_err())

        if domain_slices:
            save_slices_res = await self._extraction_job_repo.save_slices(domain_slices)
            if save_slices_res.is_err:
                raise_for_domain_error(save_slices_res.unwrap_err())

        logger.info(
            "mdm_extract_slices_planned",
            job_id=job_id,
            correlation_id=clean_corr,
            requested_by_system=requested_by_system,
            vendor_count=len(vendor_groups),
            slice_count=len(domain_slices),
            unmapped_count=len(unmapped),
        )
        return plan

    @activity_tier(ActivityQueueTarget.EGRESS)
    @activity.defn(name="energy.dispatch_hes_extract_slice")
    async def dispatch_hes_extract_slice(
        self, req: DispatchSliceRequestDto
    ) -> DispatchSliceResultDto:
        """Load Claim-Check meter serials from storage, dispatch to HES, and mark DISPATCHED."""
        connector_res = self._hes_registry.resolve(req.slice.hes_vendor)
        if connector_res.is_err:
            raise_for_domain_error(connector_res.unwrap_err())

        manifest_res = await self._object_storage.get_bytes(req.slice.meter_serials_uri)
        if manifest_res.is_err:
            raise_for_domain_error(manifest_res.unwrap_err())
        meter_serials = tuple(_parse_serial_list_bytes(manifest_res.unwrap()))
        if not meter_serials:
            raise_temporal_non_retryable_error(
                code="INVALID_METER_MANIFEST",
                message=f"Meter manifest '{req.slice.meter_serials_uri}' contains zero serials.",
            )

        spec = HesSliceDispatchSpec(
            slice_id=req.slice.slice_id,
            job_id=req.slice.job_id,
            correlation_id=req.correlation_id,
            hes_vendor=req.slice.hes_vendor,
            hes_endpoint_key=req.slice.hes_endpoint_key,
            meter_serials=meter_serials,
            range_start_utc=_parse_aware_iso_utc(
                req.slice.slice_start_iso, field_name="slice_start_iso"
            ),
            range_end_utc=_parse_aware_iso_utc(req.slice.slice_end_iso, field_name="slice_end_iso"),
            callback_url=req.callback_url,
            idempotency_key=f"hes:extract:{req.correlation_id}:{req.slice.slice_id}",
        )
        dispatch_res = await connector_res.unwrap().dispatch_interval_extract(spec)
        if dispatch_res.is_err:
            raise_for_domain_error(dispatch_res.unwrap_err())
        ack = dispatch_res.unwrap()

        update_res = await self._extraction_job_repo.update_slice_status(
            slice_id=req.slice.slice_id,
            status=ExtractionSliceStatus.DISPATCHED,
            updated_at_utc=self._clock(),
        )
        if update_res.is_err:
            err = update_res.unwrap_err()
            # If async callback already delivered this slice before retry ran, treat as idempotent OK.
            if not isinstance(err, ConflictError):
                raise_for_domain_error(err)

        return DispatchSliceResultDto(
            slice_id=req.slice.slice_id,
            hes_vendor=req.slice.hes_vendor,
            external_request_id=ack.external_request_id,
            delivery_ledger_id=ack.delivery_ledger_id or "",
        )

    @activity_tier(ActivityQueueTarget.BATCH)
    @activity.defn(name="energy.deliver_silver_slice_to_mdm")
    async def deliver_silver_slice_to_mdm(
        self, req: SliceDeliverRequestDto
    ) -> SliceDeliverResultDto:
        """Fetch normalized Silver bytes from Object Storage and deliver idempotently to MDM."""
        mdm_res = self._mdm_registry.resolve(req.requested_by_system)
        if mdm_res.is_err:
            raise_for_domain_error(mdm_res.unwrap_err())

        payload_res = await self._object_storage.get_bytes(req.silver_uri)
        if payload_res.is_err:
            raise_for_domain_error(payload_res.unwrap_err())

        metadata = BatchDeliveryMetadata(
            batch_id=req.batch_id,
            hes_vendor=req.hes_vendor,
            record_count=req.record_count,
            payload_sha256=req.payload_sha256,
            correlation_id=req.correlation_id,
            silver_uri=req.silver_uri,
        )
        deliver_res = await mdm_res.unwrap().deliver_silver_batch(
            payload_bytes=payload_res.unwrap(),
            idempotency_key=_mdm_delivery_idempotency_key(
                req.requested_by_system, req.correlation_id, req.slice_id, req.batch_id
            ),
            metadata=metadata,
        )
        if deliver_res.is_err:
            raise_for_domain_error(deliver_res.unwrap_err())
        receipt = deliver_res.unwrap()

        update_res = await self._extraction_job_repo.update_slice_status(
            slice_id=req.slice_id,
            status=ExtractionSliceStatus.DELIVERED,
            batch_manifest_id=req.batch_id,
            updated_at_utc=self._clock(),
        )
        if update_res.is_err:
            raise_for_domain_error(update_res.unwrap_err())

        return SliceDeliverResultDto(
            slice_id=req.slice_id,
            batch_id=req.batch_id,
            delivery_ledger_id=receipt.delivery_ledger_id,
            external_ack_id=receipt.external_ack_id,
            delivered=True,
        )

    @activity_tier(ActivityQueueTarget.BATCH)
    @activity.defn(name="energy.deliver_consolidated_batches_to_mdm")
    async def deliver_consolidated_batches_to_mdm(
        self, req: ConsolidatedDeliverRequestDto
    ) -> list[SliceDeliverResultDto]:
        """Deliver all ready multi-HES Silver batches with heartbeats and per-batch isolation."""
        mdm_check = self._mdm_registry.resolve(req.requested_by_system)
        if mdm_check.is_err:
            raise_for_domain_error(mdm_check.unwrap_err())

        results: list[SliceDeliverResultDto] = []
        total = len(req.batches)
        for idx, batch in enumerate(req.batches):
            if activity.in_activity():
                activity.heartbeat(f"consolidated:{idx}/{total}")
            try:
                res = await self.deliver_silver_slice_to_mdm(
                    SliceDeliverRequestDto(
                        correlation_id=req.correlation_id,
                        requested_by_system=req.requested_by_system,
                        slice_id=batch.slice_id,
                        batch_id=batch.batch_id,
                        silver_uri=batch.silver_uri,
                        record_count=batch.record_count,
                        payload_sha256=batch.payload_sha256,
                        hes_vendor=batch.hes_vendor,
                    )
                )
                results.append(res)
            except ApplicationError as exc:
                if not exc.non_retryable:
                    raise
                logger.error(
                    "consolidated_mdm_batch_rejected",
                    correlation_id=req.correlation_id,
                    requested_by_system=req.requested_by_system,
                    slice_id=batch.slice_id,
                    batch_id=batch.batch_id,
                    error_type=exc.type,
                    error=str(exc),
                )
                results.append(
                    SliceDeliverResultDto(
                        slice_id=batch.slice_id,
                        batch_id=batch.batch_id,
                        delivery_ledger_id="",
                        external_ack_id=None,
                        delivered=False,
                    )
                )
        return results

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.finalize_extraction_job")
    async def finalize_extraction_job(self, req: FinalizeExtractJobRequestDto) -> str:
        """Mark failed/timed-out slices FAILED in PG (preventing Tier 2 poisoning) and close job."""
        now_utc = self._clock()
        for failed_id in req.failed_slice_ids:
            upd = await self._extraction_job_repo.update_slice_status(
                slice_id=failed_id,
                status=ExtractionSliceStatus.FAILED,
                error_code="SLICE_FAILED",
                error_detail="Marked failed during extraction job finalization.",
                updated_at_utc=now_utc,
            )
            if upd.is_err and not isinstance(upd.unwrap_err(), ConflictError):
                raise_for_domain_error(upd.unwrap_err())
        for timed_out_id in req.timed_out_slice_ids:
            upd = await self._extraction_job_repo.update_slice_status(
                slice_id=timed_out_id,
                status=ExtractionSliceStatus.FAILED,
                error_code="SLA_TIMEOUT",
                error_detail="HES did not deliver Silver batch before job SLA timeout.",
                updated_at_utc=now_utc,
            )
            if upd.is_err and not isinstance(upd.unwrap_err(), ConflictError):
                raise_for_domain_error(upd.unwrap_err())

        existing = await self._extraction_job_repo.get_job_by_id(req.job_id)
        if existing is None:
            existing = await self._extraction_job_repo.get_job_by_correlation_id(req.correlation_id)
        if existing is None:
            raise_temporal_non_retryable_error(
                code="ENTITY_NOT_FOUND",
                message=f"ExtractionJob '{req.job_id}' does not exist.",
            )

        final_status = resolve_extraction_job_status(
            total_slices=req.total_slices,
            completed_slices=req.completed_slices,
            failed_slices=req.failed_slices,
            timed_out_slices=req.timed_out_slices,
        )

        updated = ExtractionJob(
            id=existing.id,
            correlation_id=existing.correlation_id,
            temporal_workflow_id=existing.temporal_workflow_id,
            requested_by_system=existing.requested_by_system,
            range_start_utc=existing.range_start_utc,
            range_end_utc=existing.range_end_utc,
            delivery_mode=existing.delivery_mode,
            total_slices=req.total_slices,
            completed_slices=req.completed_slices,
            failed_slices=req.failed_slices + req.timed_out_slices,
            status=final_status,
            created_at_utc=existing.created_at_utc,
            completed_at_utc=now_utc,
        )
        save_res = await self._extraction_job_repo.save_job(updated)
        if save_res.is_err:
            raise_for_domain_error(save_res.unwrap_err())
        return final_status.value
