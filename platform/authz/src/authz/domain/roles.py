"""Built-in Energy Operations Cockpit capability catalog and standard utility roles."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from authz.domain.dtos import RoleDefinitionDTO
from authz.domain.enums import StandardUtilityRole, UtilityCapability


@dataclass(frozen=True)
class CapabilityDescriptor:
    """Static metadata describing a utility capability's sensitivity, MFA, and M2M eligibility."""

    code: str
    display_name: str
    description: str
    is_sensitive: bool = False
    requires_mfa: bool = False
    machine_allowed: bool = True


UTILITY_CAPABILITY_CATALOG: Mapping[str, CapabilityDescriptor] = MappingProxyType(
    {
        UtilityCapability.OPS_VIEWER.value: CapabilityDescriptor(
            code=UtilityCapability.OPS_VIEWER.value,
            display_name="Operations Viewer",
            description="Read-only visibility into Grid Health, Extractions, Lineage, Quarantine, Outages, and Connections.",
            is_sensitive=False,
            requires_mfa=False,
            machine_allowed=True,
        ),
        UtilityCapability.OPS_OPERATOR.value: CapabilityDescriptor(
            code=UtilityCapability.OPS_OPERATOR.value,
            display_name="Operations Analyst / Operator",
            description="Viewer permissions plus dry-run replay previews and quarantine reprocessing.",
            is_sensitive=False,
            requires_mfa=False,
            machine_allowed=True,
        ),
        UtilityCapability.OPS_REPLAY_ADMIN.value: CapabilityDescriptor(
            code=UtilityCapability.OPS_REPLAY_ADMIN.value,
            display_name="Surgical Replay Administrator",
            description="Execute audited 4-stage surgical replays and slice/delivery re-drives.",
            is_sensitive=True,
            requires_mfa=False,
            machine_allowed=False,
        ),
        UtilityCapability.SECURITY_AUDITOR.value: CapabilityDescriptor(
            code=UtilityCapability.SECURITY_AUDITOR.value,
            display_name="Security & NERC CIP Auditor",
            description="Read-only access to lineage proofs, Bronze SHA-256 hashes, and immutable operator audit logs.",
            is_sensitive=True,
            requires_mfa=False,
            machine_allowed=True,
        ),
        UtilityCapability.PII_VIEWER.value: CapabilityDescriptor(
            code=UtilityCapability.PII_VIEWER.value,
            display_name="Utility Customer PII Viewer",
            description="Authorized unmasked access to customer account PII (names, emails, phones, street coordinates) with mandatory audit logging.",
            is_sensitive=True,
            requires_mfa=False,
            machine_allowed=False,
        ),
    }
)


BUILTIN_UTILITY_ROLES: Mapping[str, RoleDefinitionDTO] = MappingProxyType(
    {
        StandardUtilityRole.OPS_VIEWER.value: RoleDefinitionDTO(
            role_id=StandardUtilityRole.OPS_VIEWER.value,
            name="Operations Viewer",
            capabilities=frozenset({UtilityCapability.OPS_VIEWER.value}),
            is_system=True,
        ),
        StandardUtilityRole.OPS_OPERATOR.value: RoleDefinitionDTO(
            role_id=StandardUtilityRole.OPS_OPERATOR.value,
            name="Operations Operator",
            capabilities=frozenset(
                {
                    UtilityCapability.OPS_VIEWER.value,
                    UtilityCapability.OPS_OPERATOR.value,
                }
            ),
            is_system=True,
        ),
        StandardUtilityRole.OPS_REPLAY_ADMIN.value: RoleDefinitionDTO(
            role_id=StandardUtilityRole.OPS_REPLAY_ADMIN.value,
            name="Surgical Replay Administrator",
            capabilities=frozenset(
                {
                    UtilityCapability.OPS_VIEWER.value,
                    UtilityCapability.OPS_OPERATOR.value,
                    UtilityCapability.OPS_REPLAY_ADMIN.value,
                }
            ),
            is_system=True,
        ),
        StandardUtilityRole.SECURITY_AUDITOR.value: RoleDefinitionDTO(
            role_id=StandardUtilityRole.SECURITY_AUDITOR.value,
            name="Security Auditor",
            capabilities=frozenset(
                {
                    UtilityCapability.OPS_VIEWER.value,
                    UtilityCapability.SECURITY_AUDITOR.value,
                }
            ),
            is_system=True,
        ),
        StandardUtilityRole.PII_VIEWER.value: RoleDefinitionDTO(
            role_id=StandardUtilityRole.PII_VIEWER.value,
            name="Customer PII Viewer",
            capabilities=frozenset(
                {
                    UtilityCapability.OPS_VIEWER.value,
                    UtilityCapability.PII_VIEWER.value,
                }
            ),
            is_system=True,
        ),
    }
)
