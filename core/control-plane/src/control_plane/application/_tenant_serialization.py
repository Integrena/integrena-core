"""JSON serialization helpers for idempotent Control Plane tenant provisioning."""

from __future__ import annotations

import json
from datetime import datetime

from control_plane.domain import PlanTier, SaaSTenant, TenantLifecycleStatus
from seedwork import JsonDict


def serialize_tenant(tenant: SaaSTenant) -> str:
    """Serialize a ``SaaSTenant`` entity into canonical compact JSON."""
    payload: JsonDict = {
        "tenant_id": tenant.tenant_id,
        "name": tenant.name,
        "slug": tenant.slug,
        "plan_tier": tenant.plan_tier.value,
        "root_org_unit_id": tenant.root_org_unit_id,
        "lifecycle_status": tenant.lifecycle_status.value,
        "idp_issuer": tenant.idp_issuer,
        "idp_realm_name": tenant.idp_realm_name,
        "created_at_utc": tenant.created_at_utc.isoformat(),
        "updated_at_utc": tenant.updated_at_utc.isoformat(),
    }
    return json.dumps(payload, separators=(",", ":"))


def deserialize_tenant(raw: str) -> SaaSTenant:
    """Deserialize a canonical compact JSON record back into ``SaaSTenant``."""
    data = json.loads(raw)
    return SaaSTenant(
        tenant_id=str(data["tenant_id"]),
        name=str(data["name"]),
        slug=str(data["slug"]),
        plan_tier=PlanTier(str(data["plan_tier"])),
        root_org_unit_id=str(data["root_org_unit_id"]),
        lifecycle_status=TenantLifecycleStatus(str(data["lifecycle_status"])),
        idp_issuer=str(data["idp_issuer"]) if data.get("idp_issuer") is not None else None,
        idp_realm_name=(
            str(data["idp_realm_name"]) if data.get("idp_realm_name") is not None else None
        ),
        created_at_utc=datetime.fromisoformat(str(data["created_at_utc"])),
        updated_at_utc=datetime.fromisoformat(str(data["updated_at_utc"])),
    )
