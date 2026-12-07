"""Cloud-agnostic secret provider port (backed by K8s External Secrets Operator / Vault / File)."""

from __future__ import annotations

from typing import Protocol

from integrena_canonical import DomainError, Result


class SecretProviderPort(Protocol):
    """Reads secrets by logical reference key without any cloud-vendor SDK coupling."""

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]: ...
