"""Pure unit tests for integrena-connectors secret port contract."""

from __future__ import annotations

from integrena_canonical import DomainError, Result
from integrena_connectors import SecretProviderPort


class _StubSecretProvider(SecretProviderPort):
    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        return Result.ok(f"secret:{secret_ref}")


def test_secret_provider_port_contract_returns_result() -> None:
    provider: SecretProviderPort = _StubSecretProvider()
    res = provider.get_secret("itron-mtls")
    assert res.is_ok
    assert res.unwrap() == "secret:itron-mtls"
