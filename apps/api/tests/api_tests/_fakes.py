"""Shared in-memory fakes and real RS256 OIDC + 4-Layer Local PDP test harness for apps/api."""

from __future__ import annotations

import ipaddress
import json
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta

import httpx
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa

from ami import CompressionCodec, StorageLayer
from api import (
    ApiRuntime,
    LineageDbSnapshot,
    LiveExtractionProgressDto,
    OpsPage,
    PipelineWithLiveMetricsDto,
    RecordDetailSnapshot,
)
from api.auth import LocalPdpAuthzRuntime
from authz import (
    HybridLocalAuthorizationEngine,
    InMemoryAuthzDirectory,
    InMemoryGlobalAuthzCatalog,
    L1LruPrincipalCache,
    MembershipDTO,
    MembershipScope,
    OidcJwksTokenVerifierAdapter,
    OrgUnitLevel,
    OrgUnitNodeDTO,
    PrincipalSnapshotDTO,
    RoleAssignmentDTO,
    StandardUtilityRole,
    TrustedIssuerDTO,
)
from canonical import (
    BatchManifest,
    BatchStatus,
    DeliveryLedgerEntry,
    DeliveryStatus,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    MeterAsset,
    OperatorAuditEntry,
    OpsHealthMetricsSnapshot,
    OutageRecord,
    OutageStatus,
    ServiceOrder,
    WorkOrder,
)
from replay import (
    ExecuteReplayCommandDTO,
    ReplayExecutionResultDTO,
    ReplayPreviewRequestDTO,
    ReplayPreviewResponseDTO,
    ReplayStatus,
    StageReplayProcessorPort,
)
from seedwork import DomainError, JsonDict, NotFoundError, Result, TransientError
from strace import TraceLineageItemDTO


class _PublicDnsResolver:
    async def resolve_ips(
        self, host: str
    ) -> tuple[ipaddress.IPv4Address | ipaddress.IPv6Address, ...]:
        _ = host
        return (ipaddress.ip_address("93.184.216.34"),)


class OidcTestHarness:
    """Real RS256 OIDC JWT issuer + 4-Layer Local PDP wired for end-to-end API testing."""

    def __init__(self, *, required_root_org_unit_id: str | None = None) -> None:
        self.issuer_url = "https://idp.utility.example/realms/grid"
        self._priv_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        pub_jwk: dict[str, object] = json.loads(
            jwt.algorithms.RSAAlgorithm.to_jwk(self._priv_key.public_key())
        )
        pub_jwk["kid"] = "test-kid-1"
        self._pub_jwk = pub_jwk

        opco = OrgUnitNodeDTO(
            "opco_root", "Acme Power", OrgUnitLevel.OPERATING_COMPANY, "opco_root"
        )
        opco_other = OrgUnitNodeDTO(
            "opco_other", "Other Utility", OrgUnitLevel.OPERATING_COMPANY, "opco_other"
        )
        div_a = OrgUnitNodeDTO("div_a", "Division A", OrgUnitLevel.DIVISION, "opco_root.div_a")
        div_ring = OrgUnitNodeDTO(
            "div_ring",
            "Ring-Fenced Division",
            OrgUnitLevel.DIVISION,
            "opco_root.div_ring",
            block_parent_inheritance=True,
        )
        principals = (
            PrincipalSnapshotDTO(
                user_id="usr_viewer",
                email="viewer@utility.example",
                memberships=(
                    MembershipDTO("opco_root", scope=MembershipScope.SUBTREE),
                    MembershipDTO("opco_other", scope=MembershipScope.SUBTREE),
                ),
                role_assignments=(
                    RoleAssignmentDTO("opco_root", StandardUtilityRole.OPS_VIEWER.value),
                    RoleAssignmentDTO("opco_other", StandardUtilityRole.OPS_VIEWER.value),
                ),
            ),
            PrincipalSnapshotDTO(
                user_id="usr_operator",
                email="operator@utility.example",
                memberships=(MembershipDTO("opco_root", scope=MembershipScope.SUBTREE),),
                role_assignments=(
                    RoleAssignmentDTO("opco_root", StandardUtilityRole.OPS_OPERATOR.value),
                ),
            ),
            PrincipalSnapshotDTO(
                user_id="usr_replay_admin",
                email="admin@utility.example",
                memberships=(MembershipDTO("opco_root", scope=MembershipScope.SUBTREE),),
                role_assignments=(
                    RoleAssignmentDTO("opco_root", StandardUtilityRole.OPS_REPLAY_ADMIN.value),
                ),
            ),
            PrincipalSnapshotDTO(
                user_id="usr_auditor",
                email="auditor@utility.example",
                memberships=(MembershipDTO("opco_root", scope=MembershipScope.SUBTREE),),
                role_assignments=(
                    RoleAssignmentDTO("opco_root", StandardUtilityRole.SECURITY_AUDITOR.value),
                ),
            ),
        )
        catalog = InMemoryGlobalAuthzCatalog(
            trusted_issuers=(
                TrustedIssuerDTO(
                    issuer_url=self.issuer_url,
                    jwks_uri=f"{self.issuer_url}/certs",
                    allowed_audiences=("integrena-api",),
                ),
            )
        )
        http_client = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, json={"keys": [self._pub_jwk]})
            )
        )
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog,
            http_client=http_client,
            resolver=_PublicDnsResolver(),
        )
        pdp = HybridLocalAuthorizationEngine(
            catalog=catalog,
            cache=L1LruPrincipalCache(),
            directory=InMemoryAuthzDirectory(
                principals=principals,
                org_units=(opco, opco_other, div_a, div_ring),
            ),
            required_root_org_unit_id=required_root_org_unit_id,
        )
        self.authz_runtime = LocalPdpAuthzRuntime(
            token_verifier=verifier,
            pdp_engine=pdp,
            default_org_unit_id="opco_root",
        )

    def mint_token(self, subject: str, *, mfa: bool = True) -> str:
        now = datetime.now(UTC)
        return jwt.encode(
            {
                "sub": subject,
                "iss": self.issuer_url,
                "aud": "integrena-api",
                "exp": int((now + timedelta(hours=1)).timestamp()),
                "iat": int(now.timestamp()),
                "jti": f"jti_{subject}",
                "amr": ["pwd", "mfa"] if mfa else ["pwd"],
            },
            self._priv_key,
            algorithm="RS256",
            headers={"kid": "test-kid-1"},
        )


class InMemoryOpsStore:
    def __init__(
        self,
        *,
        batches: Sequence[BatchManifest] = (),
        jobs: Sequence[ExtractionJob] = (),
        slices: Sequence[ExtractionSlice] = (),
        deliveries: Sequence[DeliveryLedgerEntry] = (),
        outages: Sequence[OutageRecord] = (),
        meters: Sequence[MeterAsset] = (),
        service_orders: Sequence[ServiceOrder] = (),
        work_orders: Sequence[WorkOrder] = (),
        traces: Sequence[TraceLineageItemDTO] = (),
        healthy_ping: bool = True,
    ) -> None:
        self.batches = {b.id: b for b in batches}
        self.jobs = {j.id: j for j in jobs}
        self.slices = {s.id: s for s in slices}
        self.deliveries = {d.id: d for d in deliveries}
        self.outages = {o.id: o for o in outages}
        self.meters = {m.meter_serial: m for m in meters}
        self.service_orders = {s.id: s for s in service_orders}
        self.work_orders = {w.id: w for w in work_orders}
        self.traces = list(traces)
        self.audit_entries: list[OperatorAuditEntry] = []
        self.healthy_ping = healthy_ping

    async def ping(self) -> bool:
        return self.healthy_ping

    async def get_24h_health_metrics(self, *, since_utc: datetime) -> OpsHealthMetricsSnapshot:
        recent_batches = [b for b in self.batches.values() if b.received_at_utc >= since_utc]
        return OpsHealthMetricsSnapshot(
            raw_rows_24h=sum(b.raw_row_count for b in recent_batches),
            valid_rows_24h=sum(b.valid_row_count for b in recent_batches),
            quarantined_rows_24h=sum(b.quarantined_row_count for b in recent_batches),
            duplicate_rows_24h=sum(b.duplicate_row_count for b in recent_batches),
            active_extraction_jobs=sum(
                1 for j in self.jobs.values() if j.status is ExtractionJobStatus.RUNNING
            ),
            open_outages=sum(
                1
                for o in self.outages.values()
                if o.status in (OutageStatus.OPEN, OutageStatus.ESCALATING)
            ),
            escalated_outages=sum(
                1 for o in self.outages.values() if o.status is OutageStatus.ESCALATED
            ),
            failed_deliveries_24h=sum(
                1
                for d in self.deliveries.values()
                if d.status is DeliveryStatus.FAILED and d.created_at_utc >= since_utc
            ),
        )

    async def list_batches(
        self,
        *,
        status: BatchStatus | str | None = None,
        hes_vendor: str | None = None,
        correlation_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        items = list(self.batches.values())
        if status is not None:
            st = status.value if isinstance(status, BatchStatus) else status.strip().upper()
            items = [b for b in items if b.status.value == st]
        if hes_vendor:
            items = [b for b in items if b.hes_vendor.lower() == hes_vendor.strip().lower()]
        if correlation_id:
            items = [b for b in items if b.correlation_id == correlation_id.strip()]
        if from_utc is not None:
            items = [b for b in items if b.received_at_utc >= from_utc]
        if to_utc is not None:
            items = [b for b in items if b.received_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_batch_by_id(self, batch_id: str) -> BatchManifest | None:
        return self.batches.get(batch_id)

    async def list_extraction_jobs(
        self,
        *,
        status: ExtractionJobStatus | str | None = None,
        requested_by_system: str | None = None,
        hes_vendor: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ExtractionJob]:
        items = list(self.jobs.values())
        if status is not None:
            st = status.value if isinstance(status, ExtractionJobStatus) else status.strip().upper()
            items = [j for j in items if j.status.value == st]
        if requested_by_system:
            items = [
                j
                for j in items
                if j.requested_by_system.lower() == requested_by_system.strip().lower()
            ]
        if hes_vendor:
            target_v = hes_vendor.strip().lower()
            matching_job_ids = {
                s.job_id for s in self.slices.values() if s.hes_vendor.lower() == target_v
            }
            items = [j for j in items if j.id in matching_job_ids]
        if from_utc is not None:
            items = [j for j in items if j.created_at_utc >= from_utc]
        if to_utc is not None:
            items = [j for j in items if j.created_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_extraction_job_by_id(self, job_id: str) -> ExtractionJob | None:
        return self.jobs.get(job_id)

    async def get_extraction_job_with_slices(
        self, job_id: str
    ) -> tuple[ExtractionJob, tuple[ExtractionSlice, ...]] | None:
        job = self.jobs.get(job_id)
        if job is None:
            return None
        slices = tuple(s for s in self.slices.values() if s.job_id == job_id)
        return (job, slices)

    async def get_extraction_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
        return self.slices.get(slice_id)

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeliveryLedgerEntry]:
        items = list(self.deliveries.values())
        if target_system:
            items = [d for d in items if d.target_system.lower() == target_system.strip().lower()]
        if status is not None:
            st = status.value if isinstance(status, DeliveryStatus) else status.strip().upper()
            items = [d for d in items if d.status.value == st]
        if correlation_id:
            items = [d for d in items if d.correlation_id == correlation_id.strip()]
        if external_ack_id:
            items = [d for d in items if d.external_ack_id == external_ack_id.strip()]
        if from_utc is not None:
            items = [d for d in items if d.created_at_utc >= from_utc]
        if to_utc is not None:
            items = [d for d in items if d.created_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return self.deliveries.get(delivery_id)

    async def list_outages(
        self,
        *,
        status: OutageStatus | str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[OutageRecord]:
        items = list(self.outages.values())
        if status is not None:
            st = status.value if isinstance(status, OutageStatus) else status.strip().upper()
            items = [o for o in items if o.status.value == st]
        if feeder_id:
            items = [o for o in items if o.feeder_id == feeder_id.strip()]
        if transformer_id:
            items = [o for o in items if o.transformer_id == transformer_id.strip()]
        if meter_serial:
            items = [o for o in items if o.meter_serial == meter_serial.strip()]
        if from_utc is not None:
            items = [o for o in items if o.detected_at_utc >= from_utc]
        if to_utc is not None:
            items = [o for o in items if o.detected_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def search_lineage_snapshot(self, query: str) -> LineageDbSnapshot:
        clean = query.strip()
        meter = self.meters.get(clean)
        if meter is None:
            meter = next((m for m in self.meters.values() if m.service_point_id == clean), None)
        batches_map: dict[str, BatchManifest] = {}
        if clean in self.batches:
            batches_map[clean] = self.batches[clean]
        for b in self.batches.values():
            if b.correlation_id == clean:
                batches_map[b.id] = b
        job = self.jobs.get(clean) or next(
            (j for j in self.jobs.values() if j.correlation_id == clean), None
        )
        deliveries = tuple(
            d
            for d in self.deliveries.values()
            if clean in {d.id, d.correlation_id, d.source_ref_id, d.external_ack_id}
        )
        outages = tuple(
            o
            for o in self.outages.values()
            if clean in {o.id, o.external_outage_id, o.meter_serial, o.service_point_id}
            or (meter is not None and o.meter_serial == meter.meter_serial)
        )
        so = self.service_orders.get(clean) or next(
            (
                s
                for s in self.service_orders.values()
                if clean
                in {s.external_order_id, s.service_point_id, s.meter_serial, s.correlation_id}
            ),
            None,
        )
        wo = self.work_orders.get(clean) or next(
            (
                w
                for w in self.work_orders.values()
                if clean
                in {w.external_work_order_id, w.service_point_id, w.meter_serial, w.correlation_id}
            ),
            None,
        )
        traces = tuple(t for t in self.traces if t.correlation_id == clean or t.trace_id == clean)
        return LineageDbSnapshot(
            meter_asset=meter,
            batches=tuple(batches_map.values()),
            extraction_job=job,
            deliveries=deliveries,
            outages=outages,
            service_order=so,
            work_order=wo,
            traces=traces,
        )

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        self.audit_entries.insert(0, entry)
        return Result.ok(entry)

    async def list_audit_log(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[OperatorAuditEntry]:
        items = list(self.audit_entries)
        if actor_subject:
            items = [e for e in items if e.actor_subject == actor_subject.strip()]
        if action:
            items = [e for e in items if e.action == action.strip()]
        if resource_type:
            items = [e for e in items if e.resource_type == resource_type.strip()]
        if resource_id:
            items = [e for e in items if e.resource_id == resource_id.strip()]
        if from_utc is not None:
            items = [e for e in items if e.created_at_utc >= from_utc]
        if to_utc is not None:
            items = [e for e in items if e.created_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_meter_assets(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterAsset]:
        items = list(self.meters.values())
        if hes_vendor:
            items = [m for m in items if str(m.hes_vendor) == hes_vendor.strip().lower()]
        if status:
            items = [m for m in items if m.status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                m
                for m in items
                if q in m.id.lower()
                or q in m.meter_serial.lower()
                or (m.service_point_id is not None and q in m.service_point_id.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_service_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServiceOrder]:
        items = list(self.service_orders.values())
        if status:
            items = [o for o in items if o.status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                o
                for o in items
                if q in o.id.lower()
                or q in o.external_order_id.lower()
                or q in o.service_point_id.lower()
                or (o.meter_serial is not None and q in o.meter_serial.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_work_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[WorkOrder]:
        items = list(self.work_orders.values())
        if status:
            items = [w for w in items if w.status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                w
                for w in items
                if q in w.id.lower()
                or q in w.external_work_order_id.lower()
                or q in w.service_point_id.lower()
                or (w.meter_serial is not None and q in w.meter_serial.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_record_detail_snapshot(
        self, *, entity_type: str, record_id: str
    ) -> RecordDetailSnapshot | None:
        clean_type = entity_type.strip().lower()
        clean_id = record_id.strip()
        if clean_type == "meter_asset":
            meter = next(
                (m for m in self.meters.values() if m.id == clean_id or m.meter_serial == clean_id),
                None,
            )
            if meter is None:
                return None
            dlvs = tuple(
                d
                for d in self.deliveries.values()
                if d.source_ref_id in (meter.id, meter.meter_serial)
            )
            batches = tuple(
                b for b in self.batches.values() if b.hes_vendor == str(meter.hes_vendor)
            )
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=meter.id,
                meter_asset=meter,
                batches=batches,
                deliveries=dlvs,
            )
        if clean_type == "service_order":
            so = next(
                (
                    o
                    for o in self.service_orders.values()
                    if o.id == clean_id or o.external_order_id == clean_id
                ),
                None,
            )
            if so is None:
                return None
            dlvs = tuple(
                d
                for d in self.deliveries.values()
                if d.source_ref_id == so.id
                or (so.correlation_id is not None and d.correlation_id == so.correlation_id)
            )
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=so.id,
                service_order=so,
                deliveries=dlvs,
            )
        if clean_type == "work_order":
            wo = next(
                (
                    w
                    for w in self.work_orders.values()
                    if w.id == clean_id or w.external_work_order_id == clean_id
                ),
                None,
            )
            if wo is None:
                return None
            dlvs = tuple(
                d
                for d in self.deliveries.values()
                if d.source_ref_id == wo.id
                or (wo.correlation_id is not None and d.correlation_id == wo.correlation_id)
            )
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=wo.id,
                work_order=wo,
                deliveries=dlvs,
            )
        return None


class FakeObjectStorage:
    def __init__(self, blobs: dict[str, bytes] | None = None) -> None:
        self.blobs = dict(blobs or {})

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        data = self.blobs.get(uri)
        if data is None:
            return Result.fail(NotFoundError(code="NOT_FOUND", message=f"Missing {uri}"))
        return Result.ok(data)

    async def get_byte_range(
        self, uri: str, *, offset: int, length: int
    ) -> Result[bytes, DomainError]:
        data = self.blobs.get(uri)
        if data is None:
            return Result.fail(NotFoundError(code="NOT_FOUND", message=f"Missing {uri}"))
        return Result.ok(data[offset : offset + length])

    async def stream_bytes(self, uri: str) -> AsyncIterator[bytes]:
        data = self.blobs.get(uri)
        if data is None:
            raise FileNotFoundError(uri)
        yield data

    async def open_read_stream(self, uri: str) -> Result[AsyncIterator[bytes], DomainError]:
        res = await self.get_bytes(uri)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        payload = res.unwrap()

        async def _gen() -> AsyncIterator[bytes]:
            yield payload

        return Result.ok(_gen())

    async def put_bytes(
        self, uri: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> Result[str, DomainError]:
        _ = content_type
        self.blobs[uri] = data
        return Result.ok(uri)

    async def put_partitioned(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        data: bytes,
        extension: str = "raw",
        compression: CompressionCodec = CompressionCodec.NONE,
        content_type: str = "application/octet-stream",
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        _ = (compression, content_type, partition_date_utc)
        uri = f"{layer.value}/{stream_name}/{batch_id}.{extension}"
        self.blobs[uri] = data
        return Result.ok(uri)

    async def delete(self, uri: str) -> Result[bool, DomainError]:
        return Result.ok(self.blobs.pop(uri, None) is not None)

    async def exists(self, uri: str) -> Result[bool, DomainError]:
        return Result.ok(uri in self.blobs)

    async def iter_keys(
        self, prefix: str, *, limit: int = 10_000
    ) -> Result[tuple[str, ...], DomainError]:
        return Result.ok(tuple(k for k in self.blobs if k.startswith(prefix))[:limit])

    def build_partitioned_key(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        extension: str = "raw",
        compression: CompressionCodec = CompressionCodec.NONE,
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        _ = (compression, partition_date_utc)
        return Result.ok(f"{layer.value}/{stream_name}/{batch_id}.{extension}")


class FakeTemporalOps:
    def __init__(
        self,
        progress_by_wf: dict[str, LiveExtractionProgressDto] | None = None,
        *,
        fail_progress_query: bool = False,
    ) -> None:
        self._progress = dict(progress_by_wf or {})
        self.fail_progress_query = fail_progress_query
        self.progress_queries: list[str] = []
        self.slice_replays: list[tuple[str, str, str]] = []
        self.quarantine_reprocesses: list[tuple[str, str]] = []

    async def query_extraction_progress(
        self, workflow_id: str
    ) -> Result[LiveExtractionProgressDto | None, DomainError]:
        self.progress_queries.append(workflow_id)
        if self.fail_progress_query:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal server unreachable",
                )
            )
        return Result.ok(self._progress.get(workflow_id))

    async def trigger_slice_replay(
        self,
        *,
        job_id: str,
        slice_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        _ = (correlation_id, actor_subject, reason, payload_override)
        self.slice_replays.append((job_id, slice_id, reason))
        return Result.ok(f"wf-slice-replay-{slice_id}")

    async def trigger_quarantine_reprocess(
        self,
        *,
        batch_id: str,
        quarantine_uri: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        _ = (actor_subject, reason, payload_override)
        self.quarantine_reprocesses.append((batch_id, quarantine_uri))
        return Result.ok(f"wf-quarantine-reprocess-{batch_id}")


class FakeReplayCoordinator:
    def __init__(self) -> None:
        self.executed: list[ExecuteReplayCommandDTO] = []
        self._by_key: dict[str, ReplayExecutionResultDTO] = {}

    def register_processor(self, processor: StageReplayProcessorPort) -> None:
        _ = processor

    async def preview(
        self, request: ReplayPreviewRequestDTO
    ) -> Result[ReplayPreviewResponseDTO, DomainError]:
        now = datetime.now(UTC)
        return Result.ok(
            ReplayPreviewResponseDTO(
                target_id=request.target_id,
                target_type=request.target_type,
                target_stage=request.target_stage,
                affected_entity_count=1,
                total_record_count=98,
                window_start_utc=now - timedelta(hours=1),
                window_end_utc=now,
                estimated_duration_seconds=2.5,
                will_deliver_to_egress=True,
                requires_idempotency_key=True,
            )
        )

    async def execute(
        self, command: ExecuteReplayCommandDTO
    ) -> Result[ReplayExecutionResultDTO, DomainError]:
        existing = self._by_key.get(command.idempotency_key)
        if existing is not None:
            return Result.ok(
                ReplayExecutionResultDTO(
                    replay_id=existing.replay_id,
                    target_id=existing.target_id,
                    target_type=existing.target_type,
                    trace_id=existing.trace_id,
                    target_stage=existing.target_stage,
                    status=existing.status,
                    initiated_at_utc=existing.initiated_at_utc,
                    was_idempotency_hit=True,
                )
            )
        self.executed.append(command)
        out = ReplayExecutionResultDTO(
            replay_id=f"ig_rpl_{len(self.executed)}",
            target_id=command.target_id,
            target_type=command.target_type,
            trace_id=f"ig_trc_replay_{len(self.executed)}",
            target_stage=command.target_stage,
            status=ReplayStatus.COMPLETED,
            initiated_at_utc=datetime.now(UTC),
            was_idempotency_hit=False,
        )
        self._by_key[command.idempotency_key] = out
        return Result.ok(out)


class FakePipelineCatalog:
    def __init__(self, items: Sequence[PipelineWithLiveMetricsDto] = ()) -> None:
        self._items = tuple(items)

    async def list_pipelines(self) -> tuple[PipelineWithLiveMetricsDto, ...]:
        return self._items


def build_test_runtime(
    *,
    harness: OidcTestHarness,
    ops_store: InMemoryOpsStore,
    storage: FakeObjectStorage | None = None,
    temporal_ops: FakeTemporalOps | None = None,
    replay_coordinator: FakeReplayCoordinator | None = None,
    pipeline_catalog: FakePipelineCatalog | None = None,
    trusted_proxy_cidrs: tuple[str, ...] = (),
    cell_org_unit_id: str | None = None,
) -> ApiRuntime:
    return ApiRuntime(
        authz_runtime=harness.authz_runtime,
        ops_store=ops_store,
        object_storage=storage,
        temporal_ops=temporal_ops,
        replay_coordinator=replay_coordinator,
        pipeline_catalog=pipeline_catalog,
        trusted_proxy_cidrs=trusted_proxy_cidrs,
        cell_org_unit_id=cell_org_unit_id,
    )
