"""Declarative ``integrena.modules`` manifest for ``sample_saas`` with PG16 overlay metadata."""

from __future__ import annotations

from pathlib import Path

from authz import CapabilityDescriptor
from runtime.manifest import (
    EntityDefinition,
    ModuleManifest,
    ScopedUniqueOverlaySpec,
    TenantTableOverlaySpec,
)
from seedwork import CallableRef


def build_module() -> ModuleManifest:
    """Declare ``sample_saas`` capabilities, ORM loader, Alembic dir, and PG RLS overlay spec."""
    return ModuleManifest(
        name="sample_saas",
        display_title="Sample Multi-Tenant SaaS Product",
        entities=(
            EntityDefinition(
                entity_key="workspace_item",
                canonical_type="WORKSPACE_ITEM",
                label="Workspace Item",
                table_name="sample_workspace_items",
            ),
        ),
        capability_descriptors=(
            CapabilityDescriptor(
                code="sample_saas:items:read",
                display_name="Read Sample Workspace Items",
                description="List workspace items belonging to the active tenant.",
            ),
            CapabilityDescriptor(
                code="sample_saas:items:write",
                display_name="Create Sample Workspace Items",
                description="Create new workspace items in the active tenant workspace.",
            ),
        ),
        api_module_factory=CallableRef("sample_saas.api", "build_api_module"),
        tables_loader=CallableRef("sample_saas.models", "register_tables"),
        migrations_dir=(Path(__file__).resolve().parent / "migrations" / "versions"),
        tenant_overlay_specs=(
            TenantTableOverlaySpec(
                table_name="sample_workspace_items",
                unique_constraints=(
                    ScopedUniqueOverlaySpec(
                        table="sample_workspace_items",
                        constraint_name="uq_sample_workspace_items_slug",
                        columns=("slug",),
                    ),
                ),
            ),
        ),
    )


__all__ = ["build_module"]
