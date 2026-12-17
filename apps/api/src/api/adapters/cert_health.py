"""X.509 mTLS certificate expiry inspector (async offloaded, full PEM chain & K8s ..data safe)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import structlog
from cryptography import x509

from api.ports import (
    CertExpiryStatus,
    CircuitBreakerState,
    ConnectionHealthDto,
    ConnectionHealthPort,
)
from connections import (
    ConnectionRepositoryPort,
    ConnectionTestStatus,
)
from security import sanitize_url_for_logging

logger = structlog.get_logger(__name__)

_WARNING_THRESHOLD_DAYS = 30
_CRITICAL_THRESHOLD_DAYS = 7
_MAX_CERT_FILE_BYTES = 1024 * 1024  # 1 MiB ceiling for PEM chains


@dataclass(frozen=True)
class CertInspectionResult:
    """Structured X.509 certificate expiry evaluation."""

    status: CertExpiryStatus
    expires_at_utc: datetime | None = None
    days_remaining: int | None = None
    subject: str | None = None
    detail: str | None = None


def inspect_pem_cert_bytes(
    pem_bytes: bytes,
    *,
    now_utc: datetime | None = None,
) -> CertInspectionResult:
    """Parse all PEM X.509 certificates in a chain and classify earliest expiry / validity window."""
    try:
        certs = x509.load_pem_x509_certificates(pem_bytes)
    except ValueError as exc:
        return CertInspectionResult(
            status=CertExpiryStatus.ERROR,
            detail=f"Invalid PEM certificate: {exc}",
        )
    if not certs:
        return CertInspectionResult(
            status=CertExpiryStatus.ERROR,
            detail="PEM bundle contained zero X.509 certificates.",
        )

    ref_now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    leaf_subject = certs[0].subject.rfc4514_string()

    # Check not_valid_before_utc across the full chain first (premature cert breaks mTLS immediately).
    for cert in certs:
        not_before = cert.not_valid_before_utc.astimezone(UTC)
        if not_before > ref_now:
            return CertInspectionResult(
                status=CertExpiryStatus.ERROR,
                expires_at_utc=cert.not_valid_after_utc.astimezone(UTC),
                days_remaining=int(
                    (cert.not_valid_after_utc.astimezone(UTC) - ref_now).total_seconds() // 86_400
                ),
                subject=leaf_subject,
                detail=f"Certificate '{cert.subject.rfc4514_string()}' is not valid until {not_before.isoformat()}.",
            )

    earliest_cert = min(certs, key=lambda c: c.not_valid_after_utc.astimezone(UTC))
    expires_at = earliest_cert.not_valid_after_utc.astimezone(UTC)
    delta_days = int((expires_at - ref_now).total_seconds() // 86_400)

    if expires_at <= ref_now:
        status = CertExpiryStatus.EXPIRED
    elif delta_days <= _CRITICAL_THRESHOLD_DAYS:
        status = CertExpiryStatus.CRITICAL
    elif delta_days <= _WARNING_THRESHOLD_DAYS:
        status = CertExpiryStatus.WARNING
    else:
        status = CertExpiryStatus.HEALTHY

    return CertInspectionResult(
        status=status,
        expires_at_utc=expires_at,
        days_remaining=delta_days,
        subject=leaf_subject,
    )


def _read_bounded_file_bytes(path: Path, *, max_bytes: int) -> bytes:
    with path.open("rb") as fh:
        data = fh.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise ValueError(f"Certificate file exceeds maximum allowed size of {max_bytes} bytes.")
    return data


_DEFAULT_MTLS_CERT_FILENAME = "client.crt"


def inspect_pem_cert_file(
    cert_path: str | Path,
    *,
    now_utc: datetime | None = None,
    allowed_cert_root: Path | None = None,
    max_file_bytes: int = _MAX_CERT_FILE_BYTES,
) -> CertInspectionResult:
    """Safely inspect a mounted PEM file or bundle dir (K8s ..data & root confinement safe)."""
    symlink_path = Path(cert_path)
    root_resolved = (
        allowed_cert_root.resolve(strict=False) if allowed_cert_root is not None else None
    )
    last_err: Exception | None = None
    for attempt in range(2):
        try:
            if root_resolved is not None and not symlink_path.resolve(strict=False).is_relative_to(
                root_resolved
            ):
                return CertInspectionResult(
                    status=CertExpiryStatus.ERROR,
                    detail="Certificate path escapes allowed_cert_root boundary.",
                )
            resolved = symlink_path.resolve(strict=True)
            if root_resolved is not None and not resolved.is_relative_to(root_resolved):
                return CertInspectionResult(
                    status=CertExpiryStatus.ERROR,
                    detail="Certificate path escapes allowed_cert_root boundary.",
                )
            if resolved.is_dir():
                dir_cert_link = resolved / _DEFAULT_MTLS_CERT_FILENAME
                if root_resolved is not None and not dir_cert_link.resolve(
                    strict=False
                ).is_relative_to(root_resolved):
                    return CertInspectionResult(
                        status=CertExpiryStatus.ERROR,
                        detail="Certificate path escapes allowed_cert_root boundary.",
                    )
                resolved = dir_cert_link.resolve(strict=True)
                if root_resolved is not None and not resolved.is_relative_to(root_resolved):
                    return CertInspectionResult(
                        status=CertExpiryStatus.ERROR,
                        detail="Certificate path escapes allowed_cert_root boundary.",
                    )
            if not resolved.is_file():
                return CertInspectionResult(
                    status=CertExpiryStatus.ERROR,
                    detail="Certificate path is not a regular file.",
                )
            # Read the verified resolved path directly (retried once on ENOENT during kubelet ..data atomic swap).
            pem_bytes = _read_bounded_file_bytes(resolved, max_bytes=max_file_bytes)
            return inspect_pem_cert_bytes(pem_bytes, now_utc=now_utc)
        except FileNotFoundError as exc:
            last_err = exc
            if attempt == 0:
                continue
            return CertInspectionResult(
                status=CertExpiryStatus.ERROR,
                detail="Certificate file not found on mounted secret volume.",
            )
        except (OSError, ValueError, RuntimeError) as exc:
            return CertInspectionResult(
                status=CertExpiryStatus.ERROR,
                detail=f"Unable to read certificate file: {exc}",
            )
    return CertInspectionResult(
        status=CertExpiryStatus.ERROR,
        detail=f"Unable to read certificate file: {last_err}",
    )


class RepositoryConnectionHealthAdapter(ConnectionHealthPort):
    """Unified ConnectionHealthPort inspecting PostgreSQL-managed ConnectionSpec rows & mTLS certs."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        allowed_cert_root: Path | None = None,
        circuit_state_provider: Callable[[str], str] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._repo = connection_repo
        self._allowed_cert_root = allowed_cert_root
        self._circuit_state_provider = circuit_state_provider
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    def _resolve_circuit_state(self, connection_id: str) -> CircuitBreakerState:
        if self._circuit_state_provider is None:
            return CircuitBreakerState.CLOSED
        raw = self._circuit_state_provider(connection_id).strip().upper()
        try:
            return CircuitBreakerState(raw)
        except ValueError:
            logger.error(
                "connection_circuit_state_invalid",
                connection_id=connection_id,
                raw_state=raw,
            )
            return CircuitBreakerState.OPEN

    async def list_connection_health(self) -> tuple[ConnectionHealthDto, ...]:
        now_utc = self._clock()
        connections = await self._repo.list_connections()
        results: list[ConnectionHealthDto] = []
        for conn in connections:
            circuit_state = self._resolve_circuit_state(conn.slug)
            if conn.mtls_cert_path:
                if self._allowed_cert_root is None:
                    cert_info = CertInspectionResult(
                        status=CertExpiryStatus.ERROR,
                        detail="mTLS certificate root (INTEGRENA_MTLS_DIR) is not configured.",
                    )
                else:
                    cert_target = self._allowed_cert_root / conn.mtls_cert_path
                    cert_info = await asyncio.to_thread(
                        inspect_pem_cert_file,
                        cert_target,
                        now_utc=now_utc,
                        allowed_cert_root=self._allowed_cert_root,
                    )
            else:
                cert_info = CertInspectionResult(status=CertExpiryStatus.NOT_CONFIGURED)

            if cert_info.status in (
                CertExpiryStatus.EXPIRED,
                CertExpiryStatus.ERROR,
                CertExpiryStatus.CRITICAL,
            ):
                logger.error(
                    "connection_mtls_cert_unhealthy",
                    connection_id=conn.id,
                    slug=conn.slug,
                    cert_status=cert_info.status.value,
                    days_remaining=cert_info.days_remaining,
                    detail=cert_info.detail,
                )
            elif cert_info.status is CertExpiryStatus.WARNING:
                logger.info(
                    "connection_mtls_cert_expiring_soon",
                    connection_id=conn.id,
                    slug=conn.slug,
                    cert_status=cert_info.status.value,
                    days_remaining=cert_info.days_remaining,
                )

            reachable = (
                conn.last_test_status
                not in (ConnectionTestStatus.UNREACHABLE, ConnectionTestStatus.CERT_ERROR)
                and circuit_state is not CircuitBreakerState.OPEN
                and cert_info.status not in (CertExpiryStatus.EXPIRED, CertExpiryStatus.ERROR)
            )
            results.append(
                ConnectionHealthDto(
                    connection_id=conn.id,
                    name=conn.name,
                    vendor=conn.vendor,
                    protocol=conn.protocol.value,
                    endpoint_url=sanitize_url_for_logging(conn.endpoint_url),
                    reachable=reachable,
                    circuit_state=circuit_state,
                    cert_status=cert_info.status,
                    cert_expires_at_utc=cert_info.expires_at_utc,
                    cert_days_remaining=cert_info.days_remaining,
                    cert_subject=cert_info.subject,
                    detail=cert_info.detail,
                )
            )
        return tuple(results)
