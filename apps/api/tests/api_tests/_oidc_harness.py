"""Real RS256 OIDC JWT issuer and 4-Layer Local PDP test harness for apps/api."""

from __future__ import annotations

import ipaddress
import json
from datetime import UTC, datetime, timedelta

import httpx
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa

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
from http_api import LocalPdpAuthzRuntime


class _PublicDnsResolver:
    """Deterministic public DNS resolver for in-memory OIDC JWKS fetches."""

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
