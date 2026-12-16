"""PostgreSQL-parity in-memory repository adapters for simulator & outage burst verification."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime

from delivery_ledger import (
    DeliveryClaimOutcome,
    DeliveryClaimResult,
    DeliveryLedgerEntry,
    DeliveryStatus,
    IdempotencyPayloadMismatchError,
)
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    MeterAsset,
    MeterAssetVeeSnapshot,
    MeterTopologySnapshot,
    OutageRecord,
    OutageSeverity,
    OutageStatus,
)
from entity_map import GlobalEntityMapEntry
from seedwork import ConflictError, DomainError, JsonDict, NotFoundError, Result, ValidationError

_SEVERITY_RANK: dict[OutageSeverity, int] = {
    OutageSeverity.SINGLE_METER: 1,
    OutageSeverity.TRANSFORMER: 2,
    OutageSeverity.FEEDER: 3,
}

_ALLOWED_BATCH_TRANSITIONS: dict[BatchStatus, frozenset[BatchStatus]] = {
    BatchStatus.RECEIVED: frozenset(
        {BatchStatus.PROCESSING, BatchStatus.NORMALIZED, BatchStatus.FAILED}
    ),
    BatchStatus.FAILED: frozenset({BatchStatus.PROCESSING}),
    BatchStatus.PROCESSING: frozenset(
        {BatchStatus.PROCESSING, BatchStatus.NORMALIZED, BatchStatus.FAILED}
    ),
    BatchStatus.NORMALIZED: frozenset({BatchStatus.DELIVERED}),
    BatchStatus.DELIVERED: frozenset(),
}

_COMPACT_PAYLOAD_SENTINEL: JsonDict = {"_compact_omitted": True}


def _require_aware_utc(ts: datetime, *, field_name: str) -> Result[datetime, DomainError]:
    if ts.tzinfo is None or ts.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="NAIVE_TIMESTAMP",
                message=f"{field_name} must be timezone-aware UTC.",
                remediation_hint="Attach explicit UTC tzinfo before calling repository methods.",
            )
        )
    return Result.ok(ts.astimezone(UTC))


def _strip_optional(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


class InMemoryMeterAssetStore:
    """PostgreSQL-parity in-memory ``MeterAssetRepositoryPort`` with SCD-2 ordering invariants."""

    def __init__(self, assets: Sequence[MeterAsset] = ()) -> None:
        self._by_serial: dict[str, list[MeterAsset]] = {}
        self._by_id: set[str] = set()
        for asset in assets:
            self._by_serial.setdefault(asset.meter_serial.strip(), []).append(asset)
            self._by_id.add(asset.id)

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
        versions = self._by_serial.get(meter_serial.strip(), [])
        for asset in reversed(versions):
            if asset.is_current:
                return asset
        return None

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]:
        found: dict[str, MeterAsset] = {}
        for serial in meter_serials:
            cleaned = serial.strip()
            asset = await self.get_current_by_serial(cleaned)
            if asset is not None:
                found[cleaned] = asset
        return found

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        at_res = _require_aware_utc(at_utc, field_name="at_utc")
        if at_res.is_err:
            raise ValueError(at_res.unwrap_err().message)
        target = at_res.unwrap()
        versions = sorted(
            self._by_serial.get(meter_serial.strip(), []),
            key=lambda a: a.effective_from_utc,
            reverse=True,
        )
        for asset in versions:
            if asset.effective_from_utc <= target and (
                asset.effective_to_utc is None or target < asset.effective_to_utc
            ):
                return asset
        return None

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        eff_res = _require_aware_utc(asset.effective_from_utc, field_name="effective_from_utc")
        if eff_res.is_err:
            return Result.fail(eff_res.unwrap_err())
        if asset.id in self._by_id:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_METER_ASSET_ID",
                    message=f"MeterAsset id '{asset.id}' already exists.",
                    remediation_hint="Generate a fresh asset ID for each SCD-2 version.",
                )
            )
        serial = asset.meter_serial.strip()
        versions = self._by_serial.setdefault(serial, [])
        for idx, existing in enumerate(versions):
            if existing.is_current:
                if existing.has_same_business_state(asset):
                    return Result.ok(existing)
                if asset.effective_from_utc <= existing.effective_from_utc:
                    return Result.fail(
                        ValidationError(
                            code="INVALID_SCD2_TRANSITION",
                            message=(
                                f"New MeterAsset version for '{serial}' must have "
                                "effective_from_utc strictly greater than current version."
                            ),
                            remediation_hint="Provide a strictly newer UTC effective_from_utc timestamp.",
                        )
                    )
                versions[idx] = replace(
                    existing,
                    is_current=False,
                    effective_to_utc=asset.effective_from_utc,
                )
        versions.append(asset)
        self._by_id.add(asset.id)
        return Result.ok(asset)

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]:
        snapshots: list[MeterAssetVeeSnapshot] = []
        wanted = {s.strip() for s in meter_serials if s.strip()}
        for serial in sorted(wanted):
            for asset in self._by_serial.get(serial, ()):
                snapshots.append(
                    MeterAssetVeeSnapshot(
                        meter_serial=asset.meter_serial,
                        effective_from_utc=asset.effective_from_utc,
                        effective_to_utc=asset.effective_to_utc,
                        iana_timezone=asset.iana_timezone,
                        multiplier=asset.multiplier,
                        register_digits=asset.register_digits,
                        is_solar_bidirectional=asset.is_solar_bidirectional,
                        service_point_code=asset.service_point_code,
                    )
                )
        return tuple(snapshots)

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterTopologySnapshot]:
        found: dict[str, MeterTopologySnapshot] = {}
        for serial in meter_serials:
            cleaned = serial.strip()
            asset = await self.get_current_by_serial(cleaned)
            if asset is not None:
                found[cleaned] = MeterTopologySnapshot(
                    meter_serial=asset.meter_serial,
                    service_point_code=asset.service_point_code,
                )
        return found


class InMemoryOutageStore:
    """PostgreSQL-parity ``OutageRepositoryPort`` with two-phase ESCALATING lease fencing."""

    def __init__(self) -> None:
        self._by_external_id: dict[str, OutageRecord] = {}

    @property
    def total_records(self) -> int:
        return len(self._by_external_id)

    async def get_by_external_id(self, external_outage_id: str) -> OutageRecord | None:
        return self._by_external_id.get(external_outage_id.strip())

    async def list_open_outage_meter_serials(self, meter_serials: Sequence[str]) -> frozenset[str]:
        targets = {s.strip() for s in meter_serials if s.strip()}
        if not targets:
            return frozenset()
        return frozenset(
            rec.meter_serial
            for rec in self._by_external_id.values()
            if rec.meter_serial in targets
            and rec.status in (OutageStatus.OPEN, OutageStatus.ESCALATING, OutageStatus.ESCALATED)
        )

    async def bulk_upsert(
        self, records: Sequence[OutageRecord]
    ) -> Result[tuple[OutageRecord, ...], DomainError]:
        # Validate timestamps and deduplicate intra-batch duplicates (matching PG ON CONFLICT guard).
        deduped: dict[str, OutageRecord] = {}
        for rec in records:
            det_res = _require_aware_utc(rec.detected_at_utc, field_name="detected_at_utc")
            if det_res.is_err:
                return Result.fail(det_res.unwrap_err())
            rec_norm = replace(
                rec,
                detected_at_utc=det_res.unwrap(),
                service_point_id=_strip_optional(rec.service_point_id),
                transformer_id=_strip_optional(rec.transformer_id),
                feeder_id=_strip_optional(rec.feeder_id),
            )
            prior = deduped.get(rec_norm.external_outage_id)
            if prior is None:
                deduped[rec_norm.external_outage_id] = rec_norm
            elif prior.status is OutageStatus.RESTORED:
                # IEEE 1366 immutability: RESTORED rows freeze severity & detected_at_utc.
                deduped[rec_norm.external_outage_id] = replace(
                    prior,
                    service_point_id=rec_norm.service_point_id or prior.service_point_id,
                    transformer_id=rec_norm.transformer_id or prior.transformer_id,
                    feeder_id=rec_norm.feeder_id or prior.feeder_id,
                )
            else:
                higher = (
                    rec_norm.severity
                    if _SEVERITY_RANK[rec_norm.severity] > _SEVERITY_RANK[prior.severity]
                    else prior.severity
                )
                deduped[rec_norm.external_outage_id] = replace(
                    prior,
                    severity=higher,
                    detected_at_utc=min(prior.detected_at_utc, rec_norm.detected_at_utc),
                    service_point_id=rec_norm.service_point_id or prior.service_point_id,
                    transformer_id=rec_norm.transformer_id or prior.transformer_id,
                    feeder_id=rec_norm.feeder_id or prior.feeder_id,
                )

        persisted: list[OutageRecord] = []
        for ext_id, rec in deduped.items():
            existing = self._by_external_id.get(ext_id)
            if existing is None:
                self._by_external_id[ext_id] = rec
                persisted.append(rec)
                continue
            if existing.status is OutageStatus.RESTORED:
                merged = replace(
                    existing,
                    service_point_id=rec.service_point_id or existing.service_point_id,
                    transformer_id=rec.transformer_id or existing.transformer_id,
                    feeder_id=rec.feeder_id or existing.feeder_id,
                )
            else:
                higher_sev = (
                    rec.severity
                    if _SEVERITY_RANK[rec.severity] > _SEVERITY_RANK[existing.severity]
                    else existing.severity
                )
                merged = replace(
                    existing,
                    severity=higher_sev,
                    detected_at_utc=min(existing.detected_at_utc, rec.detected_at_utc),
                    service_point_id=rec.service_point_id or existing.service_point_id,
                    transformer_id=rec.transformer_id or existing.transformer_id,
                    feeder_id=rec.feeder_id or existing.feeder_id,
                )
            self._by_external_id[ext_id] = merged
            persisted.append(merged)
        return Result.ok(tuple(persisted))

    async def claim_overdue_open_outages(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        limit: int = 500,
    ) -> Result[tuple[OutageRecord, ...], DomainError]:
        clean_wf_id = escalation_workflow_id.strip()
        if not clean_wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Pass the Temporal workflow ID owning the escalation lease.",
                )
            )
        cutoff_res = _require_aware_utc(older_than_utc, field_name="older_than_utc")
        if cutoff_res.is_err:
            return Result.fail(cutoff_res.unwrap_err())
        now_res = _require_aware_utc(now_utc, field_name="now_utc")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        lease_res = _require_aware_utc(lease_expires_at_utc, field_name="lease_expires_at_utc")
        if lease_res.is_err:
            return Result.fail(lease_res.unwrap_err())
        if isinstance(limit, bool) or not (1 <= limit <= 2_000):
            return Result.fail(
                ValidationError(
                    code="INVALID_LIMIT",
                    message=f"limit must be an integer between 1 and 2000, got {limit!r}.",
                    remediation_hint="Use a chunked claim limit in [1, 2000].",
                )
            )

        cutoff = cutoff_res.unwrap()
        now = now_res.unwrap()
        lease_exp = lease_res.unwrap()
        if lease_exp <= now:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_LEASE",
                    message="lease_expires_at_utc must be strictly greater than now_utc.",
                    remediation_hint="Set lease_expires_at_utc into the future relative to now_utc.",
                )
            )

        candidates = [
            rec
            for rec in self._by_external_id.values()
            if rec.detected_at_utc <= cutoff
            and (
                rec.status is OutageStatus.OPEN
                or (
                    rec.status is OutageStatus.ESCALATING
                    and (
                        rec.escalation_lease_expires_at_utc is None
                        or rec.escalation_lease_expires_at_utc <= now
                    )
                )
            )
        ]
        candidates.sort(key=lambda r: (r.detected_at_utc, r.id))

        claimed: list[OutageRecord] = []
        for rec in candidates[:limit]:
            leased = replace(
                rec,
                status=OutageStatus.ESCALATING,
                escalation_group_workflow_id=clean_wf_id,
                escalation_lease_expires_at_utc=lease_exp,
            )
            self._by_external_id[rec.external_outage_id] = leased
            claimed.append(leased)
        return Result.ok(tuple(claimed))

    async def confirm_escalated(
        self,
        *,
        outage_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        clean_wf_id = escalation_workflow_id.strip()
        if not clean_wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Provide the Temporal workflow ID confirming escalation.",
                )
            )
        esc_res = _require_aware_utc(escalated_at_utc, field_name="escalated_at_utc")
        if esc_res.is_err:
            return Result.fail(esc_res.unwrap_err())
        esc_at = esc_res.unwrap()
        id_set = set(outage_ids)
        updated = 0
        for ext_id, rec in list(self._by_external_id.items()):
            if (
                rec.id in id_set
                and rec.status is OutageStatus.ESCALATING
                and rec.escalation_group_workflow_id == clean_wf_id
            ):
                self._by_external_id[ext_id] = replace(
                    rec,
                    status=OutageStatus.ESCALATED,
                    escalation_lease_expires_at_utc=None,
                    escalated_at_utc=esc_at,
                )
                updated += 1
        return Result.ok(updated)

    async def release_escalation_claim(
        self,
        *,
        outage_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]:
        clean_wf_id = escalation_workflow_id.strip()
        if not clean_wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Provide the Temporal workflow ID releasing the escalation claim.",
                )
            )
        id_set = set(outage_ids)
        released = 0
        for ext_id, rec in list(self._by_external_id.items()):
            if (
                rec.id in id_set
                and rec.status is OutageStatus.ESCALATING
                and rec.escalation_group_workflow_id == clean_wf_id
            ):
                self._by_external_id[ext_id] = replace(
                    rec,
                    status=OutageStatus.OPEN,
                    escalation_group_workflow_id=None,
                    escalation_lease_expires_at_utc=None,
                )
                released += 1
        return Result.ok(released)

    async def mark_restored(
        self,
        *,
        external_outage_id: str,
        restored_at_utc: datetime,
    ) -> Result[OutageRecord, DomainError]:
        ext_id = external_outage_id.strip()
        if not ext_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_EXTERNAL_OUTAGE_ID",
                    message="external_outage_id must be non-empty.",
                    remediation_hint="Provide a non-blank external_outage_id to mark restored.",
                )
            )
        restored_res = _require_aware_utc(restored_at_utc, field_name="restored_at_utc")
        if restored_res.is_err:
            return Result.fail(restored_res.unwrap_err())
        restored_ts = restored_res.unwrap()

        existing = self._by_external_id.get(ext_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="OUTAGE_NOT_FOUND",
                    message=f"Outage '{ext_id}' not found.",
                    remediation_hint="Ensure the outage exists before marking it restored.",
                )
            )
        if existing.status is OutageStatus.RESTORED:
            return Result.ok(existing)
        if restored_ts < existing.detected_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_RESTORE_TIMESTAMP",
                    message="restored_at_utc cannot precede outage detected_at_utc.",
                    remediation_hint="Verify HES restore clock synchronization.",
                )
            )
        restored = replace(
            existing,
            status=OutageStatus.RESTORED,
            escalation_lease_expires_at_utc=None,
            escalation_group_workflow_id=(
                None if existing.escalated_at_utc is None else existing.escalation_group_workflow_id
            ),
            restored_at_utc=restored_ts,
        )
        self._by_external_id[ext_id] = restored
        return Result.ok(restored)


class InMemoryBatchManifestStore:
    """PostgreSQL-parity ``BatchManifestRepositoryPort`` enforcing zero-loss & state guards."""

    def __init__(self) -> None:
        self._by_id: dict[str, BatchManifest] = {}
        self._by_sha: dict[str, BatchManifest] = {}

    async def get_by_id(self, batch_id: str) -> BatchManifest | None:
        return self._by_id.get(batch_id)

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None:
        return self._by_sha.get(bronze_sha256.strip().lower())

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]:
        if (
            manifest.raw_row_count < 0
            or manifest.valid_row_count < 0
            or manifest.quarantined_row_count < 0
            or manifest.duplicate_row_count < 0
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_METRICS",
                    message=f"Refusing to persist negative row counts for batch '{manifest.id}'.",
                    remediation_hint="All batch reconciliation counts must be non-negative.",
                )
            )
        norm_sha = manifest.bronze_sha256.strip().lower()
        existing_by_id = self._by_id.get(manifest.id)
        if existing_by_id is not None:
            if existing_by_id.bronze_sha256.strip().lower() != norm_sha:
                return Result.fail(
                    ConflictError(
                        code="BATCH_ID_CONFLICT",
                        message=f"Batch '{manifest.id}' already exists with a different bronze_sha256.",
                        remediation_hint="Use a unique batch_id per Bronze file.",
                    )
                )
            if manifest.status not in _ALLOWED_BATCH_TRANSITIONS[existing_by_id.status]:
                return Result.fail(
                    ConflictError(
                        code="ILLEGAL_BATCH_TRANSITION",
                        message=(
                            f"Illegal BatchManifest transition {existing_by_id.status.value} "
                            f"-> {manifest.status.value} for '{manifest.id}'."
                        ),
                        remediation_hint="Respect the monotonic BatchManifest lifecycle.",
                    )
                )
        existing_by_sha = self._by_sha.get(norm_sha)
        if existing_by_sha is not None and existing_by_sha.id != manifest.id:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_BRONZE_FILE",
                    message=f"Bronze SHA-256 '{norm_sha}' is already claimed by batch '{existing_by_sha.id}'.",
                    remediation_hint="Reuse the existing batch manifest for idempotent replay.",
                )
            )
        if (
            manifest.status in (BatchStatus.NORMALIZED, BatchStatus.DELIVERED)
            and not manifest.is_zero_loss_balanced
        ):
            return Result.fail(
                ValidationError(
                    code="ZERO_LOSS_RECONCILIATION_MISMATCH",
                    message=(
                        f"Batch '{manifest.id}' violates raw == valid + quarantined + duplicate: "
                        f"{manifest.raw_row_count} != {manifest.valid_row_count} + "
                        f"{manifest.quarantined_row_count} + {manifest.duplicate_row_count}."
                    ),
                    remediation_hint="Reconcile all parsed Bronze rows before saving NORMALIZED/DELIVERED.",
                )
            )
        stored = (
            replace(existing_by_id, status=BatchStatus.DELIVERED)
            if existing_by_id is not None
            and existing_by_id.status is BatchStatus.NORMALIZED
            and manifest.status is BatchStatus.DELIVERED
            else manifest
        )
        self._by_id[manifest.id] = stored
        self._by_sha[norm_sha] = stored
        return Result.ok(stored)


class InMemoryDeliveryLedgerStore:
    """PostgreSQL-parity ``DeliveryLedgerRepositoryPort`` with lease expiry & attempt fencing."""

    def __init__(
        self,
        *,
        retain_request_payload_json: bool = True,
        clock_override: Callable[[], datetime] | None = None,
    ) -> None:
        self._by_key: dict[str, DeliveryLedgerEntry] = {}
        self._retain_request_payload_json = retain_request_payload_json
        self._clock_override = clock_override

    @property
    def entries(self) -> tuple[DeliveryLedgerEntry, ...]:
        return tuple(self._by_key.values())

    def _strip_if_compact(self, entry: DeliveryLedgerEntry) -> DeliveryLedgerEntry:
        if self._retain_request_payload_json:
            return entry
        compact_req: JsonDict | None = (
            dict(_COMPACT_PAYLOAD_SENTINEL) if entry.outbound_payload_uri is None else None
        )
        return replace(entry, request_payload_json=compact_req, response_payload_json=None)

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return next((entry for entry in self._by_key.values() if entry.id == delivery_id), None)

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        return self._by_key.get(idempotency_key)

    async def list_by_source_ref(
        self,
        *,
        source_ref_type: str,
        source_ref_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        clean_type = str(source_ref_type).strip().upper()
        matched = [
            entry
            for entry in self._by_key.values()
            if entry.source_ref_type == clean_type and entry.source_ref_id == source_ref_id
        ]
        return matched[:limit]

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        if entry.status is not DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ValidationError(
                    code="INVALID_CLAIM_STATE",
                    message="Phase 1 claim_in_flight requires DeliveryStatus.IN_FLIGHT.",
                    remediation_hint="Construct entry via DeliveryLedgerEntry.in_flight(...).",
                )
            )
        raw_now = (
            self._clock_override()
            if self._clock_override is not None
            else (now_utc if now_utc is not None else entry.created_at_utc)
        )
        now_res = _require_aware_utc(raw_now, field_name="now_utc")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        current_utc = now_res.unwrap()

        existing = self._by_key.get(entry.idempotency_key)
        if existing is None:
            stored = self._strip_if_compact(entry)
            self._by_key[entry.idempotency_key] = stored
            return Result.ok(
                DeliveryClaimResult(entry=stored, outcome=DeliveryClaimOutcome.CLAIMED_NEW)
            )

        if (
            existing.payload_sha256 != entry.payload_sha256
            or existing.target_system != entry.target_system
        ):
            return Result.fail(
                IdempotencyPayloadMismatchError(
                    code="IDEMPOTENCY_KEY_PAYLOAD_MISMATCH",
                    message=(
                        f"Idempotency key '{entry.idempotency_key}' was previously used for "
                        f"target='{existing.target_system}', sha256='{existing.payload_sha256}'."
                    ),
                    remediation_hint="Use a distinct idempotency_key for modified payloads or targets.",
                )
            )

        if existing.status is DeliveryStatus.DELIVERED:
            return Result.ok(
                DeliveryClaimResult(entry=existing, outcome=DeliveryClaimOutcome.ALREADY_DELIVERED)
            )

        if existing.status is DeliveryStatus.IN_FLIGHT:
            if existing.is_lease_expired(now_utc=current_utc):
                return Result.ok(
                    DeliveryClaimResult(
                        entry=existing,
                        outcome=DeliveryClaimOutcome.STALE_IN_FLIGHT_REQUIRES_RECONCILIATION,
                    )
                )
            return Result.ok(
                DeliveryClaimResult(entry=existing, outcome=DeliveryClaimOutcome.ALREADY_IN_FLIGHT)
            )

        lease_secs = 300
        if entry.lease_expires_at_utc is not None:
            computed = int((entry.lease_expires_at_utc - entry.created_at_utc).total_seconds())
            if computed > 0:
                lease_secs = computed
        reclaim_res = existing.reclaim_in_flight(
            claimed_at_utc=current_utc,
            lease_seconds=lease_secs,
            request_payload_json=entry.request_payload_json,
            outbound_payload_uri=entry.outbound_payload_uri,
        )
        if reclaim_res.is_err:
            return Result.fail(reclaim_res.unwrap_err())
        reclaimed = self._strip_if_compact(reclaim_res.unwrap())
        self._by_key[entry.idempotency_key] = reclaimed
        return Result.ok(
            DeliveryClaimResult(
                entry=reclaimed,
                outcome=DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE,
            )
        )

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        if entry.status is DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ValidationError(
                    code="INVALID_DELIVERY_TRANSITION",
                    message="update_final() cannot transition a delivery ledger row back to IN_FLIGHT.",
                    remediation_hint="Use claim_in_flight() to reclaim FAILED/RETRYING rows.",
                )
            )
        existing = self._by_key.get(entry.idempotency_key)
        if existing is None or existing.id != entry.id:
            return Result.fail(
                NotFoundError(
                    code="DELIVERY_NOT_FOUND",
                    message=f"Delivery '{entry.id}' does not exist.",
                    remediation_hint="Claim the delivery in Phase 1 before updating its final state.",
                )
            )
        if existing.status is DeliveryStatus.DELIVERED:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_FINALIZED",
                    message=f"Delivery '{entry.idempotency_key}' is already DELIVERED and immutable.",
                    remediation_hint="Never overwrite an already DELIVERED ledger entry.",
                )
            )
        if existing.status is not DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ConflictError(
                    code="INVALID_DELIVERY_TRANSITION",
                    message=(
                        f"Cannot finalize delivery '{entry.idempotency_key}' from status "
                        f"'{existing.status.value}'."
                    ),
                    remediation_hint="Reclaim the delivery into IN_FLIGHT before finalizing.",
                )
            )
        if entry.attempt_count != existing.attempt_count:
            return Result.fail(
                ConflictError(
                    code="STALE_DELIVERY_ATTEMPT",
                    message=(
                        f"Stale worker attempted to finalize attempt {entry.attempt_count}; "
                        f"current ledger attempt is {existing.attempt_count}."
                    ),
                    remediation_hint="Abort stale worker update; a newer attempt owns the lease.",
                )
            )
        merged = replace(
            entry,
            outbound_payload_uri=entry.outbound_payload_uri or existing.outbound_payload_uri,
        )
        stored = self._strip_if_compact(merged)
        self._by_key[entry.idempotency_key] = stored
        return Result.ok(stored)


class InMemoryGlobalEntityMapStore:
    """PostgreSQL-parity ``GlobalEntityMapRepositoryPort`` enforcing external_id immutability."""

    def __init__(self) -> None:
        self._by_canonical: dict[tuple[str, str, str], GlobalEntityMapEntry] = {}
        self._by_external: dict[tuple[str, str, str], GlobalEntityMapEntry] = {}

    async def resolve_canonical_id(
        self,
        *,
        entity_type: str,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None:
        return self._by_external.get(
            (str(entity_type).strip().upper(), external_system.strip().lower(), external_id.strip())
        )

    async def resolve_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
    ) -> GlobalEntityMapEntry | None:
        return self._by_canonical.get(
            (
                str(entity_type).strip().upper(),
                canonical_id.strip(),
                external_system.strip().lower(),
            )
        )

    async def list_for_canonical(
        self,
        *,
        entity_type: str,
        canonical_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        clean_type = str(entity_type).strip().upper()
        clean_cid = canonical_id.strip()
        matched = [
            entry
            for (etype, cid, _sys), entry in self._by_canonical.items()
            if etype == clean_type and cid == clean_cid
        ]
        matched.sort(key=lambda e: e.external_system)
        return matched

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        ext_sys = entry.external_system.strip().lower()
        clean_cid = entry.canonical_id.strip()
        clean_ext = entry.external_id.strip()
        existing = self._by_canonical.get((entry.entity_type, clean_cid, ext_sys))
        if existing is not None:
            if existing.external_id != clean_ext:
                return Result.fail(
                    ConflictError(
                        code="GEM_EXTERNAL_ID_IMMUTABLE",
                        message=(
                            f"GEM entry for {entry.entity_type}:{clean_cid} "
                            f"is bound to external_id='{existing.external_id}'."
                        ),
                        remediation_hint="Use reassign_external_id() for audited external ID changes.",
                    )
                )
            if entry.updated_at_utc < existing.updated_at_utc:
                return Result.fail(
                    ConflictError(
                        code="STALE_GEM_UPDATE",
                        message="GEM upsert updated_at_utc precedes current entry.",
                        remediation_hint="Use monotonic UTC timestamps for GEM sync metadata.",
                    )
                )
            merged = replace(
                existing,
                last_synced_hash=(
                    entry.last_synced_hash
                    if entry.last_synced_hash is not None
                    else existing.last_synced_hash
                ),
                last_synced_at_utc=(
                    entry.last_synced_at_utc
                    if entry.last_synced_hash is not None
                    else existing.last_synced_at_utc
                ),
                updated_at_utc=entry.updated_at_utc,
            )
            self._by_canonical[(entry.entity_type, existing.canonical_id, ext_sys)] = merged
            self._by_external[(entry.entity_type, ext_sys, existing.external_id)] = merged
            return Result.ok(merged)

        conflict = self._by_external.get((entry.entity_type, ext_sys, clean_ext))
        if conflict is not None and conflict.canonical_id != clean_cid:
            return Result.fail(
                ConflictError(
                    code="GEM_CONFLICT",
                    message=(
                        f"External ID '{clean_ext}' on '{ext_sys}' is already mapped to "
                        f"canonical_id='{conflict.canonical_id}'."
                    ),
                    remediation_hint="Resolve cross-entity ID collision before upserting GEM.",
                )
            )

        self._by_canonical[(entry.entity_type, clean_cid, ext_sys)] = entry
        self._by_external[(entry.entity_type, ext_sys, clean_ext)] = entry
        return Result.ok(entry)

    async def reassign_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        clean_type = str(entity_type).strip().upper()
        clean_cid = canonical_id.strip()
        ext_sys = external_system.strip().lower()
        existing = self._by_canonical.get((clean_type, clean_cid, ext_sys))
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="GEM_NOT_FOUND",
                    message=f"No GEM entry found for {clean_type}:{clean_cid} on '{ext_sys}'.",
                    remediation_hint="Upsert the initial GEM entry before reassigning.",
                )
            )
        reassigned_res = existing.with_reassigned_external_id(
            new_external_id=new_external_id,
            updated_at_utc=updated_at_utc,
        )
        if reassigned_res.is_err:
            return Result.fail(reassigned_res.unwrap_err())
        updated = reassigned_res.unwrap()

        conflict = self._by_external.get((clean_type, ext_sys, updated.external_id))
        if conflict is not None and conflict.canonical_id != clean_cid:
            return Result.fail(
                ConflictError(
                    code="GEM_CONFLICT",
                    message=(
                        f"Target external_id '{updated.external_id}' is already bound to "
                        f"canonical_id='{conflict.canonical_id}'."
                    ),
                    remediation_hint="Reassign or retire the conflicting GEM entry first.",
                )
            )
        self._by_external.pop((clean_type, ext_sys, existing.external_id), None)
        self._by_canonical[(clean_type, clean_cid, ext_sys)] = updated
        self._by_external[(clean_type, ext_sys, updated.external_id)] = updated
        return Result.ok(updated)
