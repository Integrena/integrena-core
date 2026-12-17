"""Unit tests for fail-closed vertical capability & role catalog merging."""

from __future__ import annotations

import pytest

from authz import (
    BUILTIN_PLATFORM_ROLES,
    PLATFORM_CAPABILITY_CATALOG,
    CapabilityDescriptor,
    PlatformCapability,
    RoleDefinitionDTO,
    StandardPlatformRole,
    merge_capability_catalog,
    merge_role_definitions,
)


@pytest.mark.unit
def test_merge_capability_catalog_appends_vertical_entries() -> None:
    vertical_cap = CapabilityDescriptor(
        code="energy:disconnect:execute",
        display_name="Execute Remote Disconnect",
        description="Execute remote meter disconnect commands.",
        requires_mfa=True,
    )
    merged = merge_capability_catalog((vertical_cap,))
    assert len(merged) == len(PLATFORM_CAPABILITY_CATALOG) + 1
    assert merged["energy:disconnect:execute"] == vertical_cap


@pytest.mark.unit
def test_merge_capability_catalog_rejects_duplicate_code() -> None:
    duplicate = CapabilityDescriptor(
        code=PlatformCapability.OPS_VIEWER.value,
        display_name="Shadow Viewer",
        description="Shadow platform viewer.",
    )
    with pytest.raises(ValueError, match="Duplicate capability"):
        merge_capability_catalog((duplicate,))


@pytest.mark.unit
def test_merge_capability_catalog_rejects_blank_code() -> None:
    blank = CapabilityDescriptor(
        code="   ",
        display_name="Blank",
        description="Blank capability.",
    )
    with pytest.raises(ValueError, match="Invalid capability code"):
        merge_capability_catalog((blank,))


@pytest.mark.unit
def test_merge_capability_catalog_rejects_wildcard_code() -> None:
    wildcard = CapabilityDescriptor(
        code="energy:*",
        display_name="Wildcard",
        description="Wildcard capability.",
    )
    with pytest.raises(ValueError, match="Invalid capability code"):
        merge_capability_catalog((wildcard,))


@pytest.mark.unit
def test_merge_capability_catalog_rejects_surrounding_whitespace() -> None:
    padded = CapabilityDescriptor(
        code=" energy:read ",
        display_name="Padded",
        description="Whitespace padded capability.",
    )
    with pytest.raises(ValueError, match="surrounding whitespace"):
        merge_capability_catalog((padded,))


@pytest.mark.unit
def test_merge_role_definitions_appends_vertical_roles_with_registered_capabilities() -> None:
    vertical_cap = CapabilityDescriptor(
        code="energy:disconnect:execute",
        display_name="Execute Remote Disconnect",
        description="Execute remote meter disconnect commands.",
    )
    caps = merge_capability_catalog((vertical_cap,))
    vertical_role = RoleDefinitionDTO(
        role_id="role_energy_dispatcher",
        name="Energy Dispatcher",
        capabilities=frozenset({PlatformCapability.OPS_VIEWER.value, "energy:disconnect:execute"}),
        is_system=True,
    )
    merged = merge_role_definitions((vertical_role,), capability_catalog=caps)
    assert len(merged) == len(BUILTIN_PLATFORM_ROLES) + 1
    assert merged["role_energy_dispatcher"] == vertical_role


@pytest.mark.unit
def test_merge_role_definitions_rejects_duplicate_role_id() -> None:
    duplicate_role = RoleDefinitionDTO(
        role_id=StandardPlatformRole.OPS_VIEWER.value,
        name="Shadow Viewer",
        capabilities=frozenset({PlatformCapability.OPS_VIEWER.value}),
        is_system=True,
    )
    with pytest.raises(ValueError, match="Duplicate role_id"):
        merge_role_definitions((duplicate_role,), capability_catalog=PLATFORM_CAPABILITY_CATALOG)


@pytest.mark.unit
def test_merge_role_definitions_rejects_unregistered_capability() -> None:
    unknown_cap_role = RoleDefinitionDTO(
        role_id="role_unknown_cap",
        name="Invalid Role",
        capabilities=frozenset({"vertical:unregistered"}),
        is_system=True,
    )
    with pytest.raises(ValueError, match="unregistered capability"):
        merge_role_definitions(
            (unknown_cap_role,),
            capability_catalog=PLATFORM_CAPABILITY_CATALOG,
        )


@pytest.mark.unit
def test_merge_role_definitions_rejects_blank_role_id() -> None:
    blank_role = RoleDefinitionDTO(
        role_id=" ",
        name="Blank Role",
        capabilities=frozenset({PlatformCapability.OPS_VIEWER.value}),
        is_system=True,
    )
    with pytest.raises(ValueError, match="Invalid role_id"):
        merge_role_definitions((blank_role,), capability_catalog=PLATFORM_CAPABILITY_CATALOG)


@pytest.mark.unit
def test_merge_capability_catalog_rejects_duplicate_extra_entries() -> None:
    cap_a = CapabilityDescriptor(
        code="vertical:action",
        display_name="Action A",
        description="First.",
    )
    cap_b = CapabilityDescriptor(
        code="vertical:action",
        display_name="Action B",
        description="Second.",
    )
    with pytest.raises(ValueError, match="Duplicate capability"):
        merge_capability_catalog((cap_a, cap_b))


@pytest.mark.unit
def test_merge_capability_catalog_rejects_blank_display_name() -> None:
    cap = CapabilityDescriptor(
        code="vertical:action",
        display_name="   ",
        description="Missing display name.",
    )
    with pytest.raises(ValueError, match="non-empty display_name"):
        merge_capability_catalog((cap,))


@pytest.mark.unit
def test_merge_role_definitions_rejects_wildcard_capability() -> None:
    bad_role = RoleDefinitionDTO(
        role_id="role_wildcard",
        name="Wildcard Role",
        capabilities=frozenset({"ops:*"}),
        is_system=True,
    )
    with pytest.raises(ValueError, match="disallowed capability code"):
        merge_role_definitions((bad_role,), capability_catalog=PLATFORM_CAPABILITY_CATALOG)


@pytest.mark.unit
def test_merge_role_definitions_accepts_registered_deny_capabilities() -> None:
    restricted_role = RoleDefinitionDTO(
        role_id="role_restricted",
        name="Restricted Viewer",
        capabilities=frozenset({PlatformCapability.OPS_VIEWER.value}),
        deny_capabilities=frozenset({PlatformCapability.OPS_REPLAY_ADMIN.value}),
        is_system=True,
    )
    merged = merge_role_definitions(
        (restricted_role,),
        capability_catalog=PLATFORM_CAPABILITY_CATALOG,
    )
    assert "role_restricted" in merged


@pytest.mark.unit
def test_merge_role_definitions_accepts_star_deny_all_capability() -> None:
    deny_all_role = RoleDefinitionDTO(
        role_id="role_suspended",
        name="Suspended Role",
        capabilities=frozenset(),
        deny_capabilities=frozenset({"*"}),
        is_system=True,
    )
    merged = merge_role_definitions(
        (deny_all_role,),
        capability_catalog=PLATFORM_CAPABILITY_CATALOG,
    )
    assert "role_suspended" in merged


@pytest.mark.unit
def test_merge_role_definitions_rejects_non_system_role() -> None:
    non_system = RoleDefinitionDTO(
        role_id="role_custom_tenant",
        name="Custom Role",
        capabilities=frozenset({PlatformCapability.OPS_VIEWER.value}),
        is_system=False,
    )
    with pytest.raises(ValueError, match="is_system=True"):
        merge_role_definitions((non_system,), capability_catalog=PLATFORM_CAPABILITY_CATALOG)


@pytest.mark.unit
def test_merge_role_definitions_rejects_blank_role_name() -> None:
    blank_name = RoleDefinitionDTO(
        role_id="role_blank_name",
        name="   ",
        capabilities=frozenset({PlatformCapability.OPS_VIEWER.value}),
        is_system=True,
    )
    with pytest.raises(ValueError, match="non-empty name"):
        merge_role_definitions((blank_name,), capability_catalog=PLATFORM_CAPABILITY_CATALOG)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("bad_deny", "expected_match"),
    [
        (" ", "invalid deny_capability"),
        (" ops:replay_admin ", "invalid deny_capability"),
        ("ops:*", "disallowed wildcard deny_capability"),
        ("energy:typo_cap", "unregistered deny_capability"),
    ],
)
def test_merge_role_definitions_rejects_invalid_deny_capabilities(
    bad_deny: str,
    expected_match: str,
) -> None:
    role = RoleDefinitionDTO(
        role_id="role_bad_deny",
        name="Bad Deny Role",
        capabilities=frozenset({PlatformCapability.OPS_VIEWER.value}),
        deny_capabilities=frozenset({bad_deny}),
        is_system=True,
    )
    with pytest.raises(ValueError, match=expected_match):
        merge_role_definitions((role,), capability_catalog=PLATFORM_CAPABILITY_CATALOG)


@pytest.mark.unit
def test_merge_role_definitions_rejects_duplicate_extra_roles() -> None:
    r1 = RoleDefinitionDTO(
        role_id="role_dup",
        name="Dup 1",
        capabilities=frozenset({PlatformCapability.OPS_VIEWER.value}),
        is_system=True,
    )
    r2 = RoleDefinitionDTO(
        role_id="role_dup",
        name="Dup 2",
        capabilities=frozenset({PlatformCapability.OPS_VIEWER.value}),
        is_system=True,
    )
    with pytest.raises(ValueError, match="Duplicate role_id"):
        merge_role_definitions((r1, r2), capability_catalog=PLATFORM_CAPABILITY_CATALOG)
