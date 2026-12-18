"""Anti-Corruption projection mapping ``identity`` TrustedIssuerConfig to ``authz`` DTO."""

from __future__ import annotations

from authz import TrustedIssuerDTO
from identity.domain import TrustedIssuerConfig


def to_authz_trusted_issuer(issuer: TrustedIssuerConfig) -> TrustedIssuerDTO:
    """Project an ``identity.TrustedIssuerConfig`` domain entity into ``authz.TrustedIssuerDTO``."""
    return TrustedIssuerDTO(
        issuer_url=issuer.issuer_url,
        allowed_audiences=issuer.allowed_audiences,
        jwks_uri=issuer.jwks_uri,
        allowed_azp=issuer.allowed_azp,
        is_active=issuer.is_active,
        host_header_override=issuer.host_header_override,
    )


__all__ = ["to_authz_trusted_issuer"]
