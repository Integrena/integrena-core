"""Built-in Platform Operations Cockpit capability catalog, standard roles, and plugin merge helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from authz.domain.dtos import RoleDefinitionDTO
from authz.domain.enums import PlatformCapability, StandardPlatformRole


@dataclass(frozen=True)
class CapabilityDescriptor:
    """Static metadata describing a capability's sensitivity, MFA, and M2M eligibility."""

    code: str
    display_name: str
    description: str
    is_sensitive: bool = False
    requires_mfa: bool = False
    machine_allowed: bool = True


PLATFORM_CAPABILITY_CATALOG: Mapping[str, CapabilityDescriptor] = MappingProxyType(
    {
        PlatformCapability.OPS_VIEWER.value: CapabilityDescriptor(
            code=PlatformCapability.OPS_VIEWER.value,
            display_name="Operations Viewer",
            description="Read-only visibility into Cell Health, Operations, Lineage, Quarantine, Events, and Connections.",
            is_sensitive=False,
            requires_mfa=False,
            machine_allowed=True,
        ),
        PlatformCapability.OPS_OPERATOR.value: CapabilityDescriptor(
            code=PlatformCapability.OPS_OPERATOR.value,
            display_name="Operations Analyst / Operator",
            description="Viewer permissions plus dry-run replay previews and quarantine reprocessing.",
            is_sensitive=False,
            requires_mfa=False,
            machine_allowed=True,
        ),
        PlatformCapability.OPS_REPLAY_ADMIN.value: CapabilityDescriptor(
            code=PlatformCapability.OPS_REPLAY_ADMIN.value,
            display_name="Surgical Replay Administrator",
            description="Execute audited 4-stage surgical replays and slice/delivery re-drives.",
            is_sensitive=True,
            requires_mfa=False,
            machine_allowed=False,
        ),
        PlatformCapability.SECURITY_AUDITOR.value: CapabilityDescriptor(
            code=PlatformCapability.SECURITY_AUDITOR.value,
            display_name="Security & Compliance Auditor",
            description="Read-only access to lineage proofs, Bronze SHA-256 hashes, and immutable operator audit logs.",
            is_sensitive=True,
            requires_mfa=False,
            machine_allowed=True,
        ),
        PlatformCapability.PII_VIEWER.value: CapabilityDescriptor(
            code=PlatformCapability.PII_VIEWER.value,
            display_name="Customer PII Viewer",
            description="Authorized unmasked access to customer account PII (names, emails, phones, street coordinates) with mandatory audit logging.",
            is_sensitive=True,
            requires_mfa=False,
            machine_allowed=False,
        ),
    }
)


BUILTIN_PLATFORM_ROLES: Mapping[str, RoleDefinitionDTO] = MappingProxyType(
    {
        StandardPlatformRole.OPS_VIEWER.value: RoleDefinitionDTO(
            role_id=StandardPlatformRole.OPS_VIEWER.value,
            name="Operations Viewer",
            capabilities=frozenset({PlatformCapability.OPS_VIEWER.value}),
            is_system=True,
        ),
        StandardPlatformRole.OPS_OPERATOR.value: RoleDefinitionDTO(
            role_id=StandardPlatformRole.OPS_OPERATOR.value,
            name="Operations Operator",
            capabilities=frozenset(
                {
                    PlatformCapability.OPS_VIEWER.value,
                    PlatformCapability.OPS_OPERATOR.value,
                }
            ),
            is_system=True,
        ),
        StandardPlatformRole.OPS_REPLAY_ADMIN.value: RoleDefinitionDTO(
            role_id=StandardPlatformRole.OPS_REPLAY_ADMIN.value,
            name="Surgical Replay Administrator",
            capabilities=frozenset(
                {
                    PlatformCapability.OPS_VIEWER.value,
                    PlatformCapability.OPS_OPERATOR.value,
                    PlatformCapability.OPS_REPLAY_ADMIN.value,
                }
            ),
            is_system=True,
        ),
        StandardPlatformRole.SECURITY_AUDITOR.value: RoleDefinitionDTO(
            role_id=StandardPlatformRole.SECURITY_AUDITOR.value,
            name="Security Auditor",
            capabilities=frozenset(
                {
                    PlatformCapability.OPS_VIEWER.value,
                    PlatformCapability.SECURITY_AUDITOR.value,
                }
            ),
            is_system=True,
        ),
        StandardPlatformRole.PII_VIEWER.value: RoleDefinitionDTO(
            role_id=StandardPlatformRole.PII_VIEWER.value,
            name="Customer PII Viewer",
            capabilities=frozenset(
                {
                    PlatformCapability.OPS_VIEWER.value,
                    PlatformCapability.PII_VIEWER.value,
                }
            ),
            is_system=True,
        ),
    }
)


def merge_capability_catalog(
    extra_capabilities: Sequence[CapabilityDescriptor] = (),
) -> Mapping[str, CapabilityDescriptor]:
    """Return an immutable capability catalog merging built-in and vertical plugin capabilities."""
    merged: dict[str, CapabilityDescriptor] = dict(PLATFORM_CAPABILITY_CATALOG)
    for descriptor in extra_capabilities:
        clean_code = descriptor.code.strip()
        if not clean_code or "*" in clean_code:
            raise ValueError(f"Invalid capability code {descriptor.code!r}")
        if clean_code != descriptor.code:
            raise ValueError(
                f"Capability code must not contain surrounding whitespace: {descriptor.code!r}"
            )
        if any(ch.isspace() for ch in clean_code):
            raise ValueError(
                f"Capability code must not contain internal whitespace: {descriptor.code!r}"
            )
        if not descriptor.display_name.strip():
            raise ValueError(f"Capability {clean_code!r} must have a non-empty display_name")
        if clean_code in merged:
            raise ValueError(f"Duplicate capability registration: {clean_code!r}")
        merged[clean_code] = descriptor
    return MappingProxyType(merged)


def merge_role_definitions(
    extra_roles: Sequence[RoleDefinitionDTO] = (),
    *,
    capability_catalog: Mapping[str, CapabilityDescriptor] = PLATFORM_CAPABILITY_CATALOG,
) -> Mapping[str, RoleDefinitionDTO]:
    """Return an immutable system-role map validating uniqueness and capability references."""
    merged: dict[str, RoleDefinitionDTO] = dict(BUILTIN_PLATFORM_ROLES)
    for role in extra_roles:
        clean_role_id = role.role_id.strip()
        if (
            not clean_role_id
            or clean_role_id != role.role_id
            or any(ch.isspace() for ch in clean_role_id)
        ):
            raise ValueError(f"Invalid role_id {role.role_id!r}")
        if not role.name.strip():
            raise ValueError(f"Role {clean_role_id!r} must have a non-empty name")
        if not role.is_system:
            raise ValueError(
                f"Role {clean_role_id!r} registered in system role catalog must set is_system=True"
            )
        if clean_role_id in merged:
            raise ValueError(f"Duplicate role_id registration: {clean_role_id!r}")
        for cap_code in role.capabilities:
            clean_cap = cap_code.strip()
            if (
                not clean_cap
                or "*" in clean_cap
                or clean_cap != cap_code
                or any(ch.isspace() for ch in clean_cap)
            ):
                raise ValueError(
                    f"Role {clean_role_id!r} contains disallowed capability code {cap_code!r}"
                )
            if clean_cap not in capability_catalog:
                raise ValueError(
                    f"Role {clean_role_id!r} references unregistered capability {clean_cap!r}"
                )
        for deny_code in role.deny_capabilities:
            clean_deny = deny_code.strip()
            if not clean_deny or clean_deny != deny_code or any(ch.isspace() for ch in clean_deny):
                raise ValueError(
                    f"Role {clean_role_id!r} contains invalid deny_capability {deny_code!r}"
                )
            if clean_deny == "*":
                continue
            if "*" in clean_deny:
                raise ValueError(
                    f"Role {clean_role_id!r} contains disallowed wildcard deny_capability "
                    f"{deny_code!r}"
                )
            if clean_deny not in capability_catalog:
                raise ValueError(
                    f"Role {clean_role_id!r} references unregistered deny_capability {clean_deny!r}"
                )
        merged[clean_role_id] = role
    return MappingProxyType(merged)
