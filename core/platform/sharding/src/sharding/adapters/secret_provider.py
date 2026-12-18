"""Tenant-namespaced SecretProviderPort decorator preventing cross-tenant secret references."""

from __future__ import annotations

from secret_store import SecretProviderPort
from seedwork import DomainError, Result, ValidationError
from sharding.domain.context import require_tenant_context


class TenantScopedSecretProvider(SecretProviderPort):
    """Namespaces secret_ref lookups strictly inside the active tenant's prefix."""

    def __init__(self, *, inner: SecretProviderPort) -> None:
        self._inner = inner

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        ctx_res = require_tenant_context()
        if ctx_res.is_err:
            return Result.fail(ctx_res.unwrap_err())
        tenant_id = ctx_res.unwrap().tenant_id
        clean_ref = secret_ref.strip()
        if (
            not clean_ref
            or "/" in clean_ref
            or "\\" in clean_ref
            or ".." in clean_ref
            or "\x00" in clean_ref
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_TENANT_SECRET_REF",
                    message=f"Invalid tenant secret reference '{secret_ref}'.",
                    remediation_hint=(
                        "Provide a single-segment logical secret name without path separators or '..'."
                    ),
                )
            )
        scoped_name = f"tenants__{tenant_id}__{clean_ref}"
        scoped_res = self._inner.get_secret(scoped_name)
        if scoped_res.is_ok:
            return scoped_res
        if clean_ref.startswith(f"{tenant_id}__"):
            return self._inner.get_secret(clean_ref)
        return scoped_res
