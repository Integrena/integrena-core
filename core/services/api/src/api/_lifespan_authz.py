"""Authz directory manifest, OIDC JWKS verifier, and multi-tenant bundle assembly for API lifespan."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence

from api.adapters import load_authz_directory_manifest
from authz import (
    AuthzDirectoryPort,
    HybridLocalAuthorizationEngine,
    InMemoryGlobalAuthzCatalog,
    L1LruPrincipalCache,
    OidcJwksTokenVerifierAdapter,
    OidcTokenVerifierOptions,
    PolicyRuleDTO,
    TrustedIssuerDTO,
)
from config import RuntimeSettings, TenancyMode
from http_api import ApiTenancyBundle, ApiTenancyContext, LocalPdpAuthzRuntime
from runtime import load_tenancy_manifest
from runtime.api import resolve_api_tenancy_bundle
from runtime.catalog import ApiModuleCatalog
from secret_store import MountedSecretsProvider, SecretProviderPort
from security import SsrfPolicy, TokenCipherPort, resolve_token_cipher
from storage import ObjectStoragePort


def resolve_startup_tenancy(
    *,
    resolved: RuntimeSettings,
    base_object_storage: ObjectStoragePort,
    registered_plugin_closers: list[tuple[str, Callable[[], Awaitable[None]]]],
) -> tuple[
    ApiTenancyBundle | None,
    TokenCipherPort | None,
    SecretProviderPort | None,
    AuthzDirectoryPort,
    Sequence[PolicyRuleDTO],
]:
    """Load Authz manifest and, when MULTI_TENANT, initialize the ``integrena.tenancy`` bundle."""
    base_directory, policy_rules = load_authz_directory_manifest(
        manifest_path=resolved.authz_manifest_path,
        root_org_unit_id=resolved.cell_org_unit_id,
        instance_id=resolved.instance_id,
    )
    base_secret_provider: SecretProviderPort | None = (
        MountedSecretsProvider(resolved.secrets_dir)
        if resolved.secrets_dir is not None and resolved.secrets_dir.is_dir()
        else None
    )
    token_cipher = resolve_token_cipher(secret_lookup=base_secret_provider)
    tenancy_bundle: ApiTenancyBundle | None = None
    if resolved.tenancy_mode is TenancyMode.MULTI_TENANT:
        tenancy_manifest = load_tenancy_manifest()
        tenancy_bundle = resolve_api_tenancy_bundle(
            tenancy_manifest,
            ApiTenancyContext(
                settings=resolved,
                base_object_storage=base_object_storage,
                base_secret_provider=base_secret_provider,
                token_cipher=token_cipher,
                base_authz_directory=base_directory,
            ),
        )
        registered_plugin_closers.extend(tenancy_bundle.closers)
    return (
        tenancy_bundle,
        token_cipher,
        base_secret_provider,
        base_directory,
        policy_rules,
    )


def build_authz_runtime(
    *,
    resolved: RuntimeSettings,
    is_local: bool,
    module_catalog: ApiModuleCatalog,
    directory: AuthzDirectoryPort,
    policy_rules: Sequence[PolicyRuleDTO],
    tenancy_bundle: ApiTenancyBundle | None,
) -> tuple[OidcJwksTokenVerifierAdapter, LocalPdpAuthzRuntime]:
    """Assemble OidcJwksTokenVerifierAdapter and 4-Layer LocalPdpAuthzRuntime."""
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=resolved.oidc_issuer_url,
                jwks_uri=resolved.oidc_jwks_uri,
                allowed_audiences=resolved.oidc_allowed_audiences,
            ),
        ),
        capabilities=module_catalog.capability_catalog,
        system_roles=module_catalog.role_definitions,
        policy_rules=policy_rules,
    )
    token_verifier = OidcJwksTokenVerifierAdapter(
        catalog=catalog,
        options=OidcTokenVerifierOptions(
            ssrf_policy=SsrfPolicy(allow_http=is_local, allow_loopback=is_local),
        ),
    )
    scoped_root_org = (
        None if resolved.tenancy_mode is TenancyMode.MULTI_TENANT else resolved.cell_org_unit_id
    )
    pdp_engine = HybridLocalAuthorizationEngine(
        catalog=catalog,
        cache=L1LruPrincipalCache(),
        directory=directory,
        required_root_org_unit_id=scoped_root_org,
    )
    authz_runtime = LocalPdpAuthzRuntime(
        token_verifier=token_verifier,
        pdp_engine=pdp_engine,
        default_org_unit_id=scoped_root_org,
        tenant_scope_resolver=(
            tenancy_bundle.tenant_scope_resolver if tenancy_bundle is not None else None
        ),
    )
    return token_verifier, authz_runtime
