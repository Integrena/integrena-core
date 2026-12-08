"""Production Composition Root adapters for the Energy Operations Cockpit API.

Provides:
- ``DatabaseProviderReplayLedgerAdapter``: request-scoped ``ReplayLedgerRepositoryPort``
  backed by ``DatabaseProvider`` (safe for concurrent FastAPI requests, zero shared session).
- ``DeclarativePipelineCatalogAdapter``: serves declarative ``PipelineGraphSpec`` topology
  enriched with live 24-hour operational metrics from ``OpsStorePort``.
- ``load_cell_authz_directory``: declarative JSON manifest loader for cell-local org-unit
  hierarchies, principals, roles, and ABAC policy rules.
- ``build_object_storage_from_settings``: constructs cloud-agnostic ``ObstoreObjectStorage``
  strictly from ``CellSettings`` (zero vendor cloud SDKs, zero ``os.environ`` reads).
"""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import structlog

from ami import ObjectStoragePort
from api.ports import (
    OpsStorePort,
    PipelineCatalogPort,
    PipelineStageStatusDto,
    PipelineWithLiveMetricsDto,
)
from authz import (
    AuthzEffect,
    InMemoryAuthzDirectory,
    MembershipDTO,
    MembershipScope,
    OrgUnitLevel,
    OrgUnitNodeDTO,
    PolicyEngineType,
    PolicyRuleDTO,
    PrincipalSnapshotDTO,
    RoleAssignmentDTO,
    RoleDefinitionDTO,
    UserStatus,
)
from canonical import (
    DomainError,
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageNode,
    Result,
)
from config import CellSettings
from connectors.storage import ObstoreObjectStorage
from database import DatabaseProvider
from replay import (
    ReplayAuditRecord,
    ReplayLedgerRepositoryPort,
    ReplayStatus,
    SqlAlchemyReplayLedgerRepository,
)

if TYPE_CHECKING:
    from obstore.store import ClientConfig, S3Config

logger = structlog.get_logger(__name__)


class DatabaseProviderReplayLedgerAdapter(ReplayLedgerRepositoryPort):
    """Concurrency-safe ReplayLedgerRepositoryPort opening a fresh AsyncSession per operation."""

    def __init__(self, *, db_provider: DatabaseProvider) -> None:
        self._db_provider = db_provider

    async def get_by_idempotency_key(self, idempotency_key: str) -> ReplayAuditRecord | None:
        async with self._db_provider.session() as session:
            return await SqlAlchemyReplayLedgerRepository(session).get_by_idempotency_key(
                idempotency_key
            )

    async def create_record(self, record: ReplayAuditRecord) -> Result[bool, DomainError]:
        async with self._db_provider.session() as session:
            res = await SqlAlchemyReplayLedgerRepository(session).create_record(record)
            if res.is_err:
                await session.rollback()
                return res
            await session.commit()
            return res

    async def mark_status(
        self,
        replay_id: str,
        *,
        status: ReplayStatus,
        error_message: str | None = None,
    ) -> None:
        async with self._db_provider.session() as session:
            await SqlAlchemyReplayLedgerRepository(session).mark_status(
                replay_id, status=status, error_message=error_message
            )
            await session.commit()


def default_utility_pipeline_specs() -> tuple[PipelineGraphSpec, ...]:
    """Return the canonical read-only 4-stage Utility Cell integration pipeline topologies."""
    return (
        PipelineGraphSpec(
            pipeline_id="ami_interval_ingest",
            name="AMI Interval Ingest & Pre-VEE",
            stages=(
                PipelineStageNode(stage_id="bronze", label="Bronze Raw Landing", kind="INGEST"),
                PipelineStageNode(
                    stage_id="pre_vee", label="Pre-VEE & OBIS Normalize", kind="TRANSFORM"
                ),
                PipelineStageNode(stage_id="silver", label="Silver Iceberg & Parquet", kind="SINK"),
                PipelineStageNode(
                    stage_id="egress", label="MDM / SAP Delivery Ledger", kind="EGRESS"
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="bronze", target_stage_id="pre_vee"),
                PipelineEdge(source_stage_id="pre_vee", target_stage_id="silver"),
                PipelineEdge(source_stage_id="silver", target_stage_id="egress"),
            ),
        ),
        PipelineGraphSpec(
            pipeline_id="mdm_scheduled_extraction",
            name="MDM Scheduled Multi-HES Extraction",
            stages=(
                PipelineStageNode(
                    stage_id="extract_cmd", label="MDM Extract Command", kind="TRIGGER"
                ),
                PipelineStageNode(
                    stage_id="hes_slices", label="Parallel HES Slices", kind="WORKFLOW"
                ),
                PipelineStageNode(
                    stage_id="mdm_deliver", label="MDM Two-Phase Delivery", kind="EGRESS"
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="extract_cmd", target_stage_id="hes_slices"),
                PipelineEdge(source_stage_id="hes_slices", target_stage_id="mdm_deliver"),
            ),
        ),
        PipelineGraphSpec(
            pipeline_id="storm_outage_escalation",
            name="Storm Outage Feeder Escalation",
            stages=(
                PipelineStageNode(
                    stage_id="last_gasp", label="HES Last-Gasp Events", kind="INGEST"
                ),
                PipelineStageNode(
                    stage_id="feeder_group", label="Feeder / Transformer Lease", kind="WORKFLOW"
                ),
                PipelineStageNode(
                    stage_id="oms_publish", label="OMS Outage Publication", kind="EGRESS"
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="last_gasp", target_stage_id="feeder_group"),
                PipelineEdge(source_stage_id="feeder_group", target_stage_id="oms_publish"),
            ),
        ),
    )


class DeclarativePipelineCatalogAdapter(PipelineCatalogPort):
    """Serves declarative PipelineGraphSpec definitions enriched with live 24h DB counters."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        specs: Sequence[PipelineGraphSpec] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._specs = tuple(specs) if specs is not None else default_utility_pipeline_specs()
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    async def list_pipelines(self) -> tuple[PipelineWithLiveMetricsDto, ...]:
        since_utc = self._clock() - timedelta(hours=24)
        metrics = await self._ops_store.get_24h_health_metrics(since_utc=since_utc)
        results: list[PipelineWithLiveMetricsDto] = []
        for spec in self._specs:
            if spec.pipeline_id == "ami_interval_ingest":
                stage_metrics: tuple[PipelineStageStatusDto, ...] = (
                    PipelineStageStatusDto(stage_id="bronze", processed_24h=metrics.raw_rows_24h),
                    PipelineStageStatusDto(
                        stage_id="pre_vee",
                        processed_24h=metrics.valid_rows_24h,
                        failed_24h=metrics.quarantined_rows_24h,
                    ),
                    PipelineStageStatusDto(stage_id="silver", processed_24h=metrics.valid_rows_24h),
                    PipelineStageStatusDto(
                        stage_id="egress",
                        failed_24h=metrics.failed_deliveries_24h,
                    ),
                )
            elif spec.pipeline_id == "mdm_scheduled_extraction":
                stage_metrics = (
                    PipelineStageStatusDto(
                        stage_id="hes_slices",
                        lag_count=metrics.active_extraction_jobs,
                    ),
                    PipelineStageStatusDto(
                        stage_id="mdm_deliver",
                        failed_24h=metrics.failed_deliveries_24h,
                    ),
                )
            elif spec.pipeline_id == "storm_outage_escalation":
                stage_metrics = (
                    PipelineStageStatusDto(
                        stage_id="feeder_group",
                        lag_count=metrics.open_outages,
                    ),
                    PipelineStageStatusDto(
                        stage_id="oms_publish",
                        processed_24h=metrics.escalated_outages,
                    ),
                )
            else:
                stage_metrics = ()
            results.append(PipelineWithLiveMetricsDto(spec=spec, stage_metrics=stage_metrics))
        return tuple(results)


def _as_dict(raw: object, *, label: str) -> dict[str, object]:
    if not isinstance(raw, dict):
        raise ValueError(f"AuthZ manifest '{label}' must be a JSON object.")
    return {str(k): v for k, v in raw.items()}


def _as_list(raw: object, *, label: str) -> list[object]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError(f"AuthZ manifest '{label}' must be a JSON array.")
    return list(raw)


def _req_str(mapping: dict[str, object], key: str, *, label: str) -> str:
    val = mapping.get(key)
    if not isinstance(val, str) or not val.strip():
        raise ValueError(f"AuthZ manifest '{label}.{key}' must be a non-empty string.")
    return val.strip()


def _opt_str(mapping: dict[str, object], key: str) -> str | None:
    val = mapping.get(key)
    if val is None:
        return None
    if not isinstance(val, str):
        raise ValueError(f"AuthZ manifest field '{key}' must be a string when present.")
    stripped = val.strip()
    return stripped or None


def _str_tuple(raw: object, *, label: str) -> tuple[str, ...]:
    items = _as_list(raw, label=label)
    out: list[str] = []
    for item in items:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"AuthZ manifest '{label}' elements must be non-empty strings.")
        out.append(item.strip())
    return tuple(out)


def load_cell_authz_directory(
    *,
    manifest_path: Path | None,
    cell_org_unit_id: str,
    utility_id: str,
) -> tuple[InMemoryAuthzDirectory, tuple[PolicyRuleDTO, ...]]:
    """Load cell-local AuthZ org units, principals, roles, and ABAC rules from a JSON manifest.

    Always guarantees the cell root ``OrgUnitNodeDTO`` exists so the Local PDP hierarchy is rooted.
    """
    default_root = OrgUnitNodeDTO(
        org_unit_id=cell_org_unit_id,
        name=utility_id,
        level=OrgUnitLevel.OPERATING_COMPANY,
        hierarchy_path=cell_org_unit_id,
    )
    if manifest_path is None:
        return (InMemoryAuthzDirectory(org_units=(default_root,)), ())

    raw_text = manifest_path.read_text(encoding="utf-8")
    parsed = _as_dict(json.loads(raw_text), label="root")

    org_units: list[OrgUnitNodeDTO] = []
    seen_org_ids: set[str] = set()
    for idx, item in enumerate(_as_list(parsed.get("org_units"), label="org_units")):
        obj = _as_dict(item, label=f"org_units[{idx}]")
        org_id = _req_str(obj, "org_unit_id", label=f"org_units[{idx}]")
        org_units.append(
            OrgUnitNodeDTO(
                org_unit_id=org_id,
                name=_req_str(obj, "name", label=f"org_units[{idx}]"),
                level=OrgUnitLevel(_req_str(obj, "level", label=f"org_units[{idx}]")),
                hierarchy_path=_req_str(obj, "hierarchy_path", label=f"org_units[{idx}]"),
                block_parent_inheritance=bool(obj.get("block_parent_inheritance", False)),
                status=_opt_str(obj, "status") or "active",
            )
        )
        seen_org_ids.add(org_id)
    if cell_org_unit_id not in seen_org_ids:
        org_units.insert(0, default_root)

    roles: list[RoleDefinitionDTO] = []
    for idx, item in enumerate(_as_list(parsed.get("roles"), label="roles")):
        obj = _as_dict(item, label=f"roles[{idx}]")
        roles.append(
            RoleDefinitionDTO(
                role_id=_req_str(obj, "role_id", label=f"roles[{idx}]"),
                name=_req_str(obj, "name", label=f"roles[{idx}]"),
                capabilities=frozenset(
                    _str_tuple(obj.get("capabilities"), label=f"roles[{idx}].capabilities")
                ),
                deny_capabilities=frozenset(
                    _str_tuple(
                        obj.get("deny_capabilities"), label=f"roles[{idx}].deny_capabilities"
                    )
                ),
            )
        )

    principals: list[PrincipalSnapshotDTO] = []
    for idx, item in enumerate(_as_list(parsed.get("principals"), label="principals")):
        obj = _as_dict(item, label=f"principals[{idx}]")
        memberships: list[MembershipDTO] = []
        for m_idx, m_item in enumerate(
            _as_list(obj.get("memberships"), label=f"principals[{idx}].memberships")
        ):
            m_obj = _as_dict(m_item, label=f"principals[{idx}].memberships[{m_idx}]")
            scope_raw = _opt_str(m_obj, "scope") or MembershipScope.DIRECT.value
            memberships.append(
                MembershipDTO(
                    org_unit_id=_req_str(
                        m_obj, "org_unit_id", label=f"principals[{idx}].memberships[{m_idx}]"
                    ),
                    scope=MembershipScope(scope_raw),
                )
            )
        assignments: list[RoleAssignmentDTO] = []
        for r_idx, r_item in enumerate(
            _as_list(obj.get("role_assignments"), label=f"principals[{idx}].role_assignments")
        ):
            r_obj = _as_dict(r_item, label=f"principals[{idx}].role_assignments[{r_idx}]")
            assignments.append(
                RoleAssignmentDTO(
                    org_unit_id=_req_str(
                        r_obj,
                        "org_unit_id",
                        label=f"principals[{idx}].role_assignments[{r_idx}]",
                    ),
                    role_id=_req_str(
                        r_obj, "role_id", label=f"principals[{idx}].role_assignments[{r_idx}]"
                    ),
                )
            )
        status_raw = _opt_str(obj, "status") or UserStatus.ACTIVE.value
        principals.append(
            PrincipalSnapshotDTO(
                user_id=_req_str(obj, "user_id", label=f"principals[{idx}]"),
                status=UserStatus(status_raw),
                memberships=tuple(memberships),
                role_assignments=tuple(assignments),
            )
        )

    policy_rules: list[PolicyRuleDTO] = []
    for idx, item in enumerate(_as_list(parsed.get("policy_rules"), label="policy_rules")):
        obj = _as_dict(item, label=f"policy_rules[{idx}]")
        priority_raw = obj.get("priority", 100)
        if isinstance(priority_raw, bool) or not isinstance(priority_raw, int):
            raise ValueError(f"AuthZ manifest 'policy_rules[{idx}].priority' must be an int.")
        policy_rules.append(
            PolicyRuleDTO(
                rule_id=_req_str(obj, "rule_id", label=f"policy_rules[{idx}]"),
                org_unit_id=_req_str(obj, "org_unit_id", label=f"policy_rules[{idx}]"),
                engine=PolicyEngineType(_opt_str(obj, "engine") or PolicyEngineType.ABAC.value),
                effect=AuthzEffect(_req_str(obj, "effect", label=f"policy_rules[{idx}]")),
                resource_type_pattern=_opt_str(obj, "resource_type_pattern") or "*",
                action_pattern=_opt_str(obj, "action_pattern") or "*",
                subject_patterns=_str_tuple(
                    obj.get("subject_patterns") or ["*"],
                    label=f"policy_rules[{idx}].subject_patterns",
                ),
                priority=priority_raw,
                require_mfa=bool(obj.get("require_mfa", False)),
                classification=_opt_str(obj, "classification"),
                match_cidrs=_str_tuple(
                    obj.get("match_cidrs"), label=f"policy_rules[{idx}].match_cidrs"
                ),
                excluded_cidrs=_str_tuple(
                    obj.get("excluded_cidrs"), label=f"policy_rules[{idx}].excluded_cidrs"
                ),
            )
        )

    logger.info(
        "cell_authz_manifest_loaded",
        org_unit_count=len(org_units),
        principal_count=len(principals),
        role_count=len(roles),
        policy_rule_count=len(policy_rules),
    )
    return (
        InMemoryAuthzDirectory(
            principals=tuple(principals),
            org_units=tuple(org_units),
            roles=tuple(roles),
        ),
        tuple(policy_rules),
    )


def build_object_storage_from_settings(settings: CellSettings) -> ObjectStoragePort:
    """Build cloud-agnostic ObstoreObjectStorage strictly from CellSettings (zero vendor SDKs)."""
    endpoint = settings.object_store_endpoint.strip()
    lower = endpoint.lower()
    if lower.startswith(("memory://", "file://")):
        return ObstoreObjectStorage.from_url(endpoint)

    s3_config: S3Config = {"endpoint": endpoint}
    if settings.object_store_access_key:
        s3_config["access_key_id"] = settings.object_store_access_key
    if settings.object_store_secret_key:
        s3_config["secret_access_key"] = settings.object_store_secret_key
    client_options: ClientConfig = {"allow_http": settings.object_store_allow_http}
    return ObstoreObjectStorage.from_url(
        f"s3://{settings.object_store_bucket.strip()}",
        config=s3_config,
        client_options=client_options,
    )
