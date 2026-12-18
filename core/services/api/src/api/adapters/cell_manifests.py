"""Declarative JSON manifest loader for Utility Cell AuthZ hierarchy and policies."""

from __future__ import annotations

import json
from pathlib import Path

import structlog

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

logger = structlog.get_logger(__name__)


def _as_dict(raw: object, *, label: str) -> dict[str, object]:
    if not isinstance(raw, dict):
        raise ValueError(f"Manifest '{label}' must be a JSON object.")
    return {str(k): v for k, v in raw.items()}


def _as_list(raw: object, *, label: str) -> list[object]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError(f"Manifest '{label}' must be a JSON array.")
    return list(raw)


def _req_str(mapping: dict[str, object], key: str, *, label: str) -> str:
    val = mapping.get(key)
    if not isinstance(val, str) or not val.strip():
        raise ValueError(f"Manifest '{label}.{key}' must be a non-empty string.")
    return val.strip()


def _opt_str(mapping: dict[str, object], key: str) -> str | None:
    val = mapping.get(key)
    if val is None:
        return None
    if not isinstance(val, str):
        raise ValueError(f"Manifest field '{key}' must be a string when present.")
    stripped = val.strip()
    return stripped or None


def _str_tuple(raw: object, *, label: str) -> tuple[str, ...]:
    items = _as_list(raw, label=label)
    out: list[str] = []
    for item in items:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"Manifest '{label}' elements must be non-empty strings.")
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
            raise ValueError(f"Manifest 'policy_rules[{idx}].priority' must be an int.")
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
