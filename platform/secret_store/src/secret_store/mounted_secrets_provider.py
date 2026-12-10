"""Reads secrets strictly from mounted read-only tmpfs volumes (K8s ESO / Vault / OpenBao)."""

from __future__ import annotations

import re
from pathlib import Path

from secret_store.ports import SecretProviderPort
from seedwork import DomainError, InternalError, NotFoundError, Result, ValidationError

_VALID_SECRET_REF = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$")


class MountedSecretsProvider(SecretProviderPort):
    """Cloud-agnostic secret loader supporting Kubernetes atomic symlink mounts safely."""

    def __init__(self, secrets_dir: Path) -> None:
        self._secrets_dir = secrets_dir.resolve()

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        if not _VALID_SECRET_REF.match(secret_ref):
            return Result.fail(
                ValidationError(
                    code="INVALID_SECRET_REF",
                    message=f"Invalid secret reference '{secret_ref}'.",
                    remediation_hint="Use only alphanumeric, dot, dash, or underscore characters.",
                )
            )
        candidate = self._secrets_dir / secret_ref
        target = candidate.resolve()
        # Kubernetes mounts Secret volumes via internal `..data/..timestamp/` symlinks;
        # `is_relative_to` permits internal K8s symlinks while blocking escapes outside secrets_dir.
        if not target.is_relative_to(self._secrets_dir) or not target.is_file():
            return Result.fail(
                NotFoundError(
                    code="SECRET_NOT_FOUND",
                    message=f"Secret '{secret_ref}' is not mounted.",
                    remediation_hint="Verify Kubernetes ExternalSecret sync status in the Utility Cell.",
                )
            )
        try:
            return Result.ok(target.read_text(encoding="utf-8").strip())
        except (OSError, UnicodeDecodeError) as exc:
            return Result.fail(
                InternalError(
                    code="SECRET_READ_FAILED",
                    message=f"Failed to read mounted secret '{secret_ref}': {exc}",
                    remediation_hint="Check mounted file permissions and UTF-8 encoding in ExternalSecret.",
                )
            )
