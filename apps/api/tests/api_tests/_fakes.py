"""Shared in-memory fakes and real RS256 OIDC + 4-Layer Local PDP test harness for apps/api."""

from __future__ import annotations

import ipaddress
import json
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta

import httpx
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa

from api import (
    ApiRuntime,
    LineageDbSnapshot,
    LiveExtractionProgressDto,
    OpsPage,
    PipelineWithLiveMetricsDto,
    RecordDetailSnapshot,
    WorkflowPipelineContext,
)
from api.ops_matchers import (
    delivery_contains_meter_event as _delivery_contains_meter_event,
)
from api.ops_matchers import (
    extract_workflow_batch_records as _extract_workflow_batch_records,
)
from api.ops_matchers import (
    extract_workflow_correlation_id as _extract_workflow_correlation_id,
)
from audit import (
    OperatorAuditEntry,
    RawEventAudit,
)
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
    StandardPlatformRole,
    TrustedIssuerDTO,
)
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
)
from energy_api_plugin import EnergyDeliveryWorkflowIdResolver
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterHesBinding,
    OpsHealthMetricsSnapshot,
    OrphanCheckSummary,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from http_api import LocalPdpAuthzRuntime
from replay import (
    ExecuteReplayCommandDTO,
    ReplayExecutionResultDTO,
    ReplayPreviewRequestDTO,
    ReplayPreviewResponseDTO,
    ReplayStatus,
    StageReplayProcessorPort,
)
from seedwork import DomainError, JsonDict, NotFoundError, Result, TransientError
from storage import (
    CompressionCodec,
    StorageLayer,
)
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
                    RoleAssignmentDTO("opco_root", StandardPlatformRole.OPS_VIEWER.value),
                    RoleAssignmentDTO("opco_other", StandardPlatformRole.OPS_VIEWER.value),
                ),
            ),
            PrincipalSnapshotDTO(
                user_id="usr_operator",
                email="operator@utility.example",
                memberships=(MembershipDTO("opco_root", scope=MembershipScope.SUBTREE),),
                role_assignments=(
                    RoleAssignmentDTO("opco_root", StandardPlatformRole.OPS_OPERATOR.value),
                ),
            ),
            PrincipalSnapshotDTO(
                user_id="usr_replay_admin",
                email="admin@utility.example",
                memberships=(MembershipDTO("opco_root", scope=MembershipScope.SUBTREE),),
                role_assignments=(
                    RoleAssignmentDTO("opco_root", StandardPlatformRole.OPS_REPLAY_ADMIN.value),
                    RoleAssignmentDTO("opco_root", StandardPlatformRole.PII_VIEWER.value),
                ),
            ),
            PrincipalSnapshotDTO(
                user_id="usr_auditor",
                email="auditor@utility.example",
                memberships=(MembershipDTO("opco_root", scope=MembershipScope.SUBTREE),),
                role_assignments=(
                    RoleAssignmentDTO("opco_root", StandardPlatformRole.SECURITY_AUDITOR.value),
                ),
            ),
            PrincipalSnapshotDTO(
                user_id="usr_no_roles",
                email="noroles@utility.example",
                memberships=(MembershipDTO("opco_root", scope=MembershipScope.SUBTREE),),
                role_assignments=(),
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
        meter_events: Sequence[MeterEvent] = (),
        consumers: Sequence[Consumer] = (),
        premises: Sequence[Premise] = (),
        service_points: Sequence[ServicePoint] = (),
        meters: Sequence[MeterAsset] = (),
        hes_bindings: Sequence[MeterHesBinding] = (),
        grid_topology: Sequence[GridTopology] = (),
        service_orders: Sequence[ServiceOrder] = (),
        work_orders: Sequence[WorkOrder] = (),
        raw_events: Sequence[RawEventAudit] = (),
        traces: Sequence[TraceLineageItemDTO] = (),
        healthy_ping: bool = True,
    ) -> None:
        self.batches = {b.id: b for b in batches}
        self.jobs = {j.id: j for j in jobs}
        self.slices = {s.id: s for s in slices}
        self.deliveries = {d.id: d for d in deliveries}
        self.meter_events = {ev.id: ev for ev in meter_events}
        self.consumers = {c.account_number: c for c in consumers}
        self.premises = {p.premise_code: p for p in premises}
        self.service_points = {sp.service_point_code: sp for sp in service_points}
        self.meters = {m.meter_serial: m for m in meters}
        self.hes_bindings = {hb.meter_serial: hb for hb in hes_bindings}
        self.grid_topology = {gt.service_point_code: gt for gt in grid_topology}
        self.service_orders = {s.id: s for s in service_orders}
        self.work_orders = {w.id: w for w in work_orders}
        self.device_commands: dict[str, DeviceCommand] = {}
        self.device_command_batches: dict[str, DeviceCommandBatch] = {}
        self.raw_events = {r.id: r for r in raw_events}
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
            open_meter_events=sum(
                1
                for ev in self.meter_events.values()
                if ev.status in (MeterEventStatus.OPEN, MeterEventStatus.ESCALATING)
            ),
            escalated_meter_events=sum(
                1 for ev in self.meter_events.values() if ev.status is MeterEventStatus.ESCALATED
            ),
            failed_deliveries_24h=sum(
                1
                for d in self.deliveries.values()
                if d.status is DeliveryStatus.FAILED and d.created_at_utc >= since_utc
            ),
            open_outage_events=sum(
                1
                for ev in self.meter_events.values()
                if ev.event_category is MeterEventCategory.OUTAGE
                and ev.status in (MeterEventStatus.OPEN, MeterEventStatus.ESCALATING)
            ),
            escalated_outage_events_24h=sum(
                1
                for ev in self.meter_events.values()
                if ev.event_category is MeterEventCategory.OUTAGE
                and ev.escalated_at_utc is not None
                and ev.escalated_at_utc >= since_utc
            ),
            outage_events_24h=sum(
                1
                for ev in self.meter_events.values()
                if ev.event_category is MeterEventCategory.OUTAGE
                and ev.detected_at_utc >= since_utc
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

    async def sum_silver_interval_rows(self) -> int:
        return sum(b.valid_row_count for b in self.batches.values() if b.silver_uri is not None)

    async def get_entity_catalog_counts(self) -> dict[str, int]:
        return {
            "consumers": len(self.consumers),
            "premises": len(self.premises),
            "service_points": len(self.service_points),
            "meter_assets": len(self.meters),
            "meter_hes_bindings": len(self.hes_bindings),
            "grid_topology": len(self.grid_topology),
            "service_orders": len(self.service_orders),
            "work_orders": len(self.work_orders),
            "meter_events": len(self.meter_events),
            "device_commands": len(self.device_commands),
            "interval_readings": await self.sum_silver_interval_rows(),
        }

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        items = [b for b in self.batches.values() if b.silver_uri is not None]
        if hes_vendor and hes_vendor.strip():
            items = [b for b in items if b.hes_vendor.lower() == hes_vendor.strip().lower()]
        if batch_id and batch_id.strip():
            items = [b for b in items if b.id == batch_id.strip()]
        if source_connection_id and source_connection_id.strip():
            items = [b for b in items if b.source_connection_id == source_connection_id.strip()]
        items.sort(key=lambda b: b.received_at_utc, reverse=True)
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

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

    async def list_meter_events(
        self,
        *,
        query: str | None = None,
        event_category: MeterEventCategory | str | None = None,
        severity: MeterEventSeverity | str | None = None,
        status: MeterEventStatus | str | None = None,
        hes_vendor: str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[MeterEvent]:
        items = list(self.meter_events.values())
        if query and query.strip():
            q = query.strip().lower()
            items = [
                ev
                for ev in items
                if q in ev.id.lower()
                or q in ev.external_event_id.lower()
                or q in ev.meter_serial.lower()
                or q in ev.event_category.value.lower()
                or q in (ev.event_type_code or "").lower()
                or q in ev.severity.value.lower()
                or q in ev.status.value.lower()
                or q in (ev.feeder_id or "").lower()
                or q in (ev.transformer_id or "").lower()
                or q in (ev.service_point_id or "").lower()
                or q in ev.hes_vendor.lower()
            ]
        if event_category is not None:
            cat = (
                event_category.value
                if isinstance(event_category, MeterEventCategory)
                else event_category.strip().upper()
            )
            if cat:
                items = [ev for ev in items if ev.event_category.value == cat]
        if severity is not None:
            sev = (
                severity.value
                if isinstance(severity, MeterEventSeverity)
                else severity.strip().upper()
            )
            if sev:
                items = [ev for ev in items if ev.severity.value == sev]
        if status is not None:
            st = status.value if isinstance(status, MeterEventStatus) else status.strip().upper()
            if st:
                items = [ev for ev in items if ev.status.value == st]
        if hes_vendor and hes_vendor.strip():
            hv = hes_vendor.strip().lower()
            items = [ev for ev in items if ev.hes_vendor.lower() == hv]
        if feeder_id and feeder_id.strip():
            items = [ev for ev in items if ev.feeder_id == feeder_id.strip()]
        if transformer_id and transformer_id.strip():
            items = [ev for ev in items if ev.transformer_id == transformer_id.strip()]
        if meter_serial and meter_serial.strip():
            items = [ev for ev in items if ev.meter_serial == meter_serial.strip()]
        if from_utc is not None:
            items = [ev for ev in items if ev.detected_at_utc >= from_utc]
        if to_utc is not None:
            items = [ev for ev in items if ev.detected_at_utc <= to_utc]
        items.sort(key=lambda ev: (ev.detected_at_utc, ev.id), reverse=True)
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def search_lineage_snapshot(self, query: str) -> LineageDbSnapshot:
        clean = query.strip()
        meter = self.meters.get(clean)
        if meter is None:
            meter = next((m for m in self.meters.values() if m.service_point_code == clean), None)
        hes_binding = (
            self.hes_bindings.get(meter.meter_serial)
            if meter is not None
            else self.hes_bindings.get(clean)
        )
        if meter is None and hes_binding is not None:
            meter = self.meters.get(hes_binding.meter_serial)
        sp_lookup = (
            meter.service_point_code if meter is not None and meter.service_point_code else clean
        )
        service_point = self.service_points.get(sp_lookup)
        grid_topology = self.grid_topology.get(sp_lookup)
        batches_map: dict[str, BatchManifest] = {}
        if clean in self.batches:
            batches_map[clean] = self.batches[clean]
        for b in self.batches.values():
            if b.correlation_id == clean:
                batches_map[b.id] = b
        job = self.jobs.get(clean) or next(
            (j for j in self.jobs.values() if j.correlation_id == clean), None
        )
        deliveries_map: dict[str, DeliveryLedgerEntry] = {
            d.id: d
            for d in self.deliveries.values()
            if clean in {d.id, d.correlation_id, d.source_ref_id, d.external_ack_id}
        }
        meter_events = tuple(
            ev
            for ev in self.meter_events.values()
            if clean
            in {
                ev.id,
                ev.external_event_id,
                ev.meter_serial,
                ev.service_point_id,
                ev.feeder_id,
                ev.transformer_id,
                ev.escalation_group_workflow_id,
            }
            or (meter is not None and ev.meter_serial == meter.meter_serial)
        )
        if meter is None and meter_events:
            direct_ev = next(
                (ev for ev in meter_events if clean in (ev.id, ev.external_event_id)),
                None,
            )
            distinct_serials = {ev.meter_serial for ev in meter_events}
            primary_ev = (
                direct_ev
                if direct_ev is not None
                else (meter_events[0] if len(distinct_serials) == 1 else None)
            )
            if primary_ev is not None:
                meter = self.meters.get(primary_ev.meter_serial)
                if hes_binding is None:
                    hes_binding = self.hes_bindings.get(primary_ev.meter_serial)
                ev_sp = (
                    meter.service_point_code
                    if meter is not None and meter.service_point_code
                    else primary_ev.service_point_id
                )
                if ev_sp:
                    service_point = service_point or self.service_points.get(ev_sp)
                    grid_topology = grid_topology or self.grid_topology.get(ev_sp)
        for ev in meter_events:
            for d in self.deliveries.values():
                if _delivery_contains_meter_event(
                    d, event_id=ev.id, external_event_id=ev.external_event_id
                ):
                    deliveries_map[d.id] = d
        deliveries = tuple(deliveries_map.values())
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
            service_point=service_point,
            hes_binding=hes_binding,
            grid_topology=grid_topology,
            batches=tuple(batches_map.values()),
            extraction_job=job,
            deliveries=deliveries,
            meter_events=meter_events,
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
        source_connection_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterAsset]:
        items = list(self.meters.values())
        if hes_vendor:
            norm_v = hes_vendor.strip().lower()
            matching_serials = {
                s for s, hb in self.hes_bindings.items() if hb.hes_vendor.lower() == norm_v
            }
            items = [m for m in items if m.meter_serial in matching_serials]
        if source_connection_id:
            items = [m for m in items if m.source_connection_id == source_connection_id.strip()]
        if status:
            items = [m for m in items if m.lifecycle_status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                m
                for m in items
                if q in m.id.lower()
                or q in m.meter_serial.lower()
                or (m.service_point_code is not None and q in m.service_point_code.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_consumers(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[Consumer]:
        items = list(self.consumers.values())
        if source_connection_id:
            items = [c for c in items if c.source_connection_id == source_connection_id.strip()]
        if status:
            items = [c for c in items if c.lifecycle_status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                c
                for c in items
                if q in c.id.lower()
                or q in c.account_number.lower()
                or (c.billing_cycle is not None and q in c.billing_cycle.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_premises(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[Premise]:
        items = list(self.premises.values())
        if source_connection_id:
            items = [p for p in items if p.source_connection_id == source_connection_id.strip()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                p
                for p in items
                if q in p.id.lower()
                or q in p.premise_code.lower()
                or (p.city is not None and q in p.city.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_service_points(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServicePoint]:
        items = list(self.service_points.values())
        if source_connection_id:
            items = [sp for sp in items if sp.source_connection_id == source_connection_id.strip()]
        if status:
            items = [sp for sp in items if sp.lifecycle_status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                sp
                for sp in items
                if q in sp.id.lower()
                or q in sp.service_point_code.lower()
                or (sp.premise_code is not None and q in sp.premise_code.lower())
                or (sp.account_number is not None and q in sp.account_number.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_meter_hes_bindings(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterHesBinding]:
        items = list(self.hes_bindings.values())
        if source_connection_id:
            items = [hb for hb in items if hb.source_connection_id == source_connection_id.strip()]
        if hes_vendor:
            items = [hb for hb in items if hb.hes_vendor == hes_vendor.strip().lower()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                hb
                for hb in items
                if q in hb.id.lower()
                or q in hb.meter_serial.lower()
                or q in hb.hes_endpoint_key.lower()
                or q in hb.hes_device_id.lower()
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_grid_topology(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[GridTopology]:
        items = list(self.grid_topology.values())
        if source_connection_id:
            items = [gt for gt in items if gt.source_connection_id == source_connection_id.strip()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                gt
                for gt in items
                if q in gt.id.lower()
                or q in gt.service_point_code.lower()
                or (gt.feeder_id is not None and q in gt.feeder_id.lower())
                or (gt.transformer_id is not None and q in gt.transformer_id.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_device_commands(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommand]:
        items = list(self.device_commands.values())
        if status and status.strip():
            items = [c for c in items if c.status.value == status.strip().upper()]
        if hes_vendor and hes_vendor.strip():
            items = [c for c in items if c.hes_vendor == hes_vendor.strip().lower()]
        if batch_id and batch_id.strip():
            items = [c for c in items if c.batch_id == batch_id.strip()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                c
                for c in items
                if q in c.id.lower()
                or q in c.external_command_id.lower()
                or q in c.meter_serial.lower()
                or (c.account_number is not None and q in c.account_number.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_device_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommandBatch]:
        items = list(self.device_command_batches.values())
        if status and status.strip():
            items = [b for b in items if b.status.value == status.strip().upper()]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_orphan_quality_checks(self) -> tuple[OrphanCheckSummary, ...]:
        missing_sp = [
            m.meter_serial
            for m in self.meters.values()
            if m.is_current
            and m.service_point_code is not None
            and m.service_point_code not in self.service_points
        ]
        missing_hb = [
            m.meter_serial
            for m in self.meters.values()
            if m.is_current and m.meter_serial not in self.hes_bindings
        ]
        missing_prem = [
            sp.service_point_code
            for sp in self.service_points.values()
            if sp.premise_code is not None and sp.premise_code not in self.premises
        ]
        missing_csm = [
            sp.service_point_code
            for sp in self.service_points.values()
            if sp.account_number is not None and sp.account_number not in self.consumers
        ]
        missing_gt_sp = [
            gt.service_point_code
            for gt in self.grid_topology.values()
            if gt.service_point_code not in self.service_points
        ]
        return (
            OrphanCheckSummary(
                check_key="meter_assets_missing_service_point",
                label="Meter Assets referencing un-synced Service Points",
                source_entity_key="meter_assets",
                target_entity_key="service_points",
                orphan_count=len(missing_sp),
                sample_keys=tuple(missing_sp[:25]),
            ),
            OrphanCheckSummary(
                check_key="meter_assets_missing_hes_binding",
                label="Active Meter Assets without a Head-End System routing binding",
                source_entity_key="meter_assets",
                target_entity_key="meter_hes_bindings",
                orphan_count=len(missing_hb),
                sample_keys=tuple(missing_hb[:25]),
            ),
            OrphanCheckSummary(
                check_key="service_points_missing_premise",
                label="Service Points referencing un-synced Premises",
                source_entity_key="service_points",
                target_entity_key="premises",
                orphan_count=len(missing_prem),
                sample_keys=tuple(missing_prem[:25]),
            ),
            OrphanCheckSummary(
                check_key="service_points_missing_consumer",
                label="Service Points referencing un-synced Consumer accounts",
                source_entity_key="service_points",
                target_entity_key="consumers",
                orphan_count=len(missing_csm),
                sample_keys=tuple(missing_csm[:25]),
            ),
            OrphanCheckSummary(
                check_key="grid_topology_missing_service_point",
                label="Grid Topology records referencing un-synced Service Points",
                source_entity_key="grid_topology",
                target_entity_key="service_points",
                orphan_count=len(missing_gt_sp),
                sample_keys=tuple(missing_gt_sp[:25]),
            ),
        )

    async def list_service_orders(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServiceOrder]:
        items = list(self.service_orders.values())
        if source_connection_id:
            items = [o for o in items if o.source_connection_id == source_connection_id.strip()]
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
        source_connection_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[WorkOrder]:
        items = list(self.work_orders.values())
        if source_connection_id:
            items = [w for w in items if w.source_connection_id == source_connection_id.strip()]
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
        alias_map = {
            "consumer": "consumers",
            "consumers": "consumers",
            "premise": "premises",
            "premises": "premises",
            "service_point": "service_points",
            "service_points": "service_points",
            "meter_asset": "meter_assets",
            "meter_assets": "meter_assets",
            "meter_hes_binding": "meter_hes_bindings",
            "meter_hes_bindings": "meter_hes_bindings",
            "grid_topology": "grid_topology",
            "service_order": "service_orders",
            "service_orders": "service_orders",
            "work_order": "work_orders",
            "work_orders": "work_orders",
            "meter_event": "meter_events",
            "meter_events": "meter_events",
            "device_command": "device_commands",
            "device_commands": "device_commands",
        }
        clean_type = alias_map.get(entity_type.strip().lower())
        clean_id = record_id.strip()
        if clean_type is None or not clean_id:
            return None
        if clean_type == "consumers":
            consumer = next(
                (
                    c
                    for c in self.consumers.values()
                    if c.id == clean_id or c.account_number == clean_id
                ),
                None,
            )
            if consumer is None:
                return None
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=consumer.id,
                consumer=consumer,
            )
        if clean_type == "premises":
            premise = next(
                (
                    p
                    for p in self.premises.values()
                    if p.id == clean_id or p.premise_code == clean_id
                ),
                None,
            )
            if premise is None:
                return None
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=premise.id,
                premise=premise,
            )
        if clean_type == "service_points":
            sp = next(
                (
                    s
                    for s in self.service_points.values()
                    if s.id == clean_id or s.service_point_code == clean_id
                ),
                None,
            )
            if sp is None:
                return None
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=sp.id,
                service_point=sp,
                premise=self.premises.get(sp.premise_code) if sp.premise_code else None,
                consumer=self.consumers.get(sp.account_number) if sp.account_number else None,
                grid_topology=self.grid_topology.get(sp.service_point_code),
            )
        if clean_type == "meter_assets":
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
            hb = self.hes_bindings.get(meter.meter_serial)
            batches = (
                tuple(b for b in self.batches.values() if b.hes_vendor == hb.hes_vendor)
                if hb is not None
                else ()
            )
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=meter.id,
                meter_asset=meter,
                hes_binding=hb,
                service_point=(
                    self.service_points.get(meter.service_point_code)
                    if meter.service_point_code
                    else None
                ),
                grid_topology=(
                    self.grid_topology.get(meter.service_point_code)
                    if meter.service_point_code
                    else None
                ),
                batches=batches,
                deliveries=dlvs,
            )
        if clean_type == "meter_hes_bindings":
            hb = next(
                (
                    b
                    for b in self.hes_bindings.values()
                    if b.id == clean_id or b.meter_serial == clean_id
                ),
                None,
            )
            if hb is None:
                return None
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=hb.id,
                hes_binding=hb,
                meter_asset=self.meters.get(hb.meter_serial),
            )
        if clean_type == "grid_topology":
            gt = next(
                (
                    g
                    for g in self.grid_topology.values()
                    if g.id == clean_id or g.service_point_code == clean_id
                ),
                None,
            )
            if gt is None:
                return None
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=gt.id,
                grid_topology=gt,
                service_point=self.service_points.get(gt.service_point_code),
            )
        if clean_type == "service_orders":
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
        if clean_type == "work_orders":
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
        if clean_type == "device_commands":
            dc = next(
                (
                    c
                    for c in self.device_commands.values()
                    if c.id == clean_id or c.external_command_id == clean_id
                ),
                None,
            )
            if dc is None:
                return None
            batch = self.device_command_batches.get(dc.batch_id)
            raw_ev = (
                self.raw_events.get(batch.raw_event_id)
                if batch is not None and batch.raw_event_id is not None
                else None
            )
            dlvs = tuple(
                d
                for d in self.deliveries.values()
                if d.id in (dc.hes_delivery_ledger_id, dc.mdm_callback_delivery_id)
                or d.source_ref_id == dc.batch_id
            )
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=dc.id,
                device_command=dc,
                device_command_batch=batch,
                raw_event=raw_ev,
                deliveries=dlvs,
                workflow_id=batch.temporal_workflow_id if batch is not None else None,
            )
        if clean_type == "meter_events":
            meter_event = next(
                (
                    ev
                    for ev in self.meter_events.values()
                    if ev.id == clean_id or ev.external_event_id == clean_id
                ),
                None,
            )
            if meter_event is None:
                return None
            dlvs = tuple(
                sorted(
                    (
                        d
                        for d in self.deliveries.values()
                        if _delivery_contains_meter_event(
                            d,
                            event_id=meter_event.id,
                            external_event_id=meter_event.external_event_id,
                        )
                    ),
                    key=lambda d: (d.created_at_utc, d.id),
                )
            )
            first_dlv = next(
                (d for d in dlvs if d.correlation_id and d.correlation_id.strip()),
                None,
            )
            raw_event = (
                next(
                    (
                        r
                        for r in self.raw_events.values()
                        if first_dlv is not None
                        and first_dlv.correlation_id is not None
                        and r.correlation_id == first_dlv.correlation_id
                    ),
                    None,
                )
                if first_dlv is not None
                else None
            )
            resolved_wf_id: str | None = None
            if meter_event.escalation_group_workflow_id:
                resolved_wf_id = meter_event.escalation_group_workflow_id
            elif first_dlv is not None:
                resolved_wf_id = EnergyDeliveryWorkflowIdResolver().derive_workflow_id(first_dlv)
            meter = self.meters.get(meter_event.meter_serial)
            sp_code = meter_event.service_point_id or (meter.service_point_code if meter else None)
            sp = self.service_points.get(sp_code) if sp_code else None
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=meter_event.id,
                meter_event=meter_event,
                meter_asset=meter,
                hes_binding=self.hes_bindings.get(meter_event.meter_serial),
                service_point=sp,
                grid_topology=self.grid_topology.get(sp_code) if sp_code else None,
                premise=self.premises.get(sp.premise_code) if sp and sp.premise_code else None,
                consumer=(
                    self.consumers.get(sp.account_number) if sp and sp.account_number else None
                ),
                raw_event=raw_event,
                deliveries=dlvs,
                workflow_id=resolved_wf_id,
            )
        return None

    async def get_workflow_pipeline_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        clean_wf = workflow_id.strip()
        if not clean_wf:
            return WorkflowPipelineContext()
        corr_id = _extract_workflow_correlation_id(clean_wf)
        raw_event = next(
            (r for r in self.raw_events.values() if r.correlation_id in (corr_id, clean_wf)),
            None,
        )
        deliveries = tuple(
            d
            for d in self.deliveries.values()
            if d.correlation_id in (corr_id, clean_wf) or d.source_ref_id in (corr_id, clean_wf)
        )
        batch_records = _extract_workflow_batch_records(
            deliveries=deliveries,
            raw_event=raw_event,
            workflow_type=workflow_type,
        )
        return WorkflowPipelineContext(
            correlation_id=corr_id,
            raw_event=raw_event,
            deliveries=deliveries,
            batch_records=batch_records,
        )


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
