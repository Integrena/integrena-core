"""Hardened outbound SFTP delivery client with CWE-22 remote path containment & atomic rename."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import posixpath
import re
import secrets
from dataclasses import dataclass

import structlog

from security import scrub_string_value
from seedwork import DomainError, PayloadTooLargeError, Result, TransientError, ValidationError
from sftp.ports import (
    SftpTransferError,
    SftpTransferPort,
    SftpUploadReceipt,
)

logger = structlog.get_logger(__name__)

_SAFE_SEGMENT_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]*\Z")
_SFTP_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
_POSIX_NAME_MAX_BYTES = 255
_STAGING_OVERHEAD_BYTES = 1 + 1 + 12 + 4  # ".<filename>.<12-hex>.tmp"


@dataclass(frozen=True)
class SftpDeliveryPolicy:
    """Containment and upload safety policy for outbound SFTP file drops."""

    remote_base_dir: str
    max_file_bytes: int = 512 * 1024 * 1024  # 512 MiB
    cleanup_timeout_seconds: float = 5.0
    allowed_extensions: frozenset[str] = frozenset(
        {".csv", ".xml", ".json", ".parquet", ".gz", ".zst", ".txt", ".dat"}
    )

    def __post_init__(self) -> None:
        if _SFTP_CONTROL_CHAR_RE.search(self.remote_base_dir):
            raise ValueError("remote_base_dir must not contain control characters")
        raw = self.remote_base_dir.strip()
        if not raw or not raw.startswith("/") or raw.startswith("//") or "\\" in raw:
            raise ValueError("remote_base_dir must be a clean absolute POSIX path")
        if ".." in raw.split("/"):
            raise ValueError("remote_base_dir must not contain '..' traversal segments")
        normalized = posixpath.normpath(raw)
        if normalized == "/":
            raise ValueError("remote_base_dir must not be filesystem root '/'")
        if isinstance(self.max_file_bytes, bool) or self.max_file_bytes <= 0:
            raise ValueError("max_file_bytes must be positive")
        if isinstance(self.cleanup_timeout_seconds, bool) or self.cleanup_timeout_seconds <= 0:
            raise ValueError("cleanup_timeout_seconds must be positive")
        if not self.allowed_extensions:
            raise ValueError("allowed_extensions must be non-empty (fail-closed policy)")
        for ext in self.allowed_extensions:
            if not ext.startswith(".") or len(ext) < 2 or ext != ext.lower():
                raise ValueError(
                    f"allowed_extensions entries must be lowercase starting with '.' (got {ext!r})"
                )


class SftpOutboundClient:
    """Atomic outbound SFTP uploader (.tmp -> rename) with strict CWE-22 remote path validation."""

    def __init__(self, transfer: SftpTransferPort, policy: SftpDeliveryPolicy) -> None:
        self._transfer = transfer
        self._policy = policy
        self._base_dir = posixpath.normpath(policy.remote_base_dir.strip())

    def resolve_remote_path(self, relative_key: str) -> Result[str, DomainError]:
        if _SFTP_CONTROL_CHAR_RE.search(relative_key):
            return Result.fail(
                ValidationError(
                    code="SFTP_PATH_TRAVERSAL_BLOCKED",
                    message="Rejected SFTP remote key containing forbidden control characters.",
                    remediation_hint="Provide a clean relative POSIX path under remote_base_dir.",
                )
            )
        cleaned = relative_key.strip()
        if not cleaned or "\\" in cleaned or cleaned.startswith("/"):
            return Result.fail(
                ValidationError(
                    code="SFTP_PATH_TRAVERSAL_BLOCKED",
                    message=f"Rejected unsafe SFTP remote key '{scrub_string_value(relative_key)}'.",
                    remediation_hint="Provide a clean relative POSIX path under remote_base_dir.",
                )
            )
        segments = cleaned.split("/")
        for seg in segments:
            if (
                seg in ("", ".", "..")
                or seg.startswith(".")
                or ".." in seg
                or not _SAFE_SEGMENT_RE.match(seg)
            ):
                return Result.fail(
                    ValidationError(
                        code="SFTP_PATH_TRAVERSAL_BLOCKED",
                        message=f"Rejected unsafe SFTP path segment '{scrub_string_value(seg)}'.",
                        remediation_hint="Use alphanumeric-led segments without dotfiles, '.', or '..'.",
                    )
                )
            if len(seg.encode("utf-8")) > _POSIX_NAME_MAX_BYTES:
                return Result.fail(
                    ValidationError(
                        code="SFTP_FILENAME_TOO_LONG",
                        message=(
                            f"SFTP path segment exceeds POSIX 255-byte NAME_MAX: "
                            f"'{scrub_string_value(seg)[:40]}...'."
                        ),
                        remediation_hint="Shorten remote directory or filename segment.",
                    )
                )

        filename = segments[-1]
        if len(filename.encode("utf-8")) + _STAGING_OVERHEAD_BYTES > _POSIX_NAME_MAX_BYTES:
            return Result.fail(
                ValidationError(
                    code="SFTP_FILENAME_TOO_LONG",
                    message="SFTP filename leaves insufficient room for atomic .tmp staging suffix.",
                    remediation_hint="Keep remote filename <= 237 UTF-8 bytes.",
                )
            )

        ext = posixpath.splitext(filename)[1].lower()
        if ext not in self._policy.allowed_extensions:
            return Result.fail(
                ValidationError(
                    code="SFTP_DISALLOWED_EXTENSION",
                    message=f"File extension '{ext}' is not permitted by SftpDeliveryPolicy.",
                    remediation_hint="Use an approved drop file extension.",
                )
            )
        joined = posixpath.normpath(posixpath.join(self._base_dir, *segments))
        prefix = self._base_dir.rstrip("/") + "/"
        if not joined.startswith(prefix):
            return Result.fail(
                ValidationError(
                    code="SFTP_PATH_TRAVERSAL_BLOCKED",
                    message=f"Resolved remote path '{joined}' escapes base directory '{self._base_dir}'.",
                    remediation_hint="Keep remote keys strictly inside remote_base_dir.",
                )
            )
        return Result.ok(joined)

    async def upload_atomic(
        self,
        *,
        relative_key: str,
        payload: bytes,
    ) -> Result[SftpUploadReceipt, DomainError]:
        if len(payload) > self._policy.max_file_bytes:
            return Result.fail(
                PayloadTooLargeError(
                    code="SFTP_PAYLOAD_TOO_LARGE",
                    message=(
                        f"Payload size ({len(payload)} bytes) exceeds SFTP ceiling "
                        f"({self._policy.max_file_bytes} bytes)."
                    ),
                    remediation_hint="Split outbound drop into smaller batches.",
                )
            )
        path_res = self.resolve_remote_path(relative_key)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        target_path = path_res.unwrap()
        parent_dir, filename = posixpath.split(target_path)
        staging_path = posixpath.join(parent_dir, f".{filename}.{secrets.token_hex(6)}.tmp")
        digest = hashlib.sha256(payload).hexdigest()

        async def _cleanup_staging() -> None:
            try:
                await self._transfer.remove(staging_path)
            except (OSError, SftpTransferError) as cleanup_exc:
                safe_cleanup_error = scrub_string_value(str(cleanup_exc))
                logger.error(
                    "sftp_staging_cleanup_failed",
                    staging_path=staging_path,
                    error=safe_cleanup_error,
                )

        renamed = False
        try:
            await self._transfer.write_bytes(staging_path, payload)
            await self._transfer.rename(staging_path, target_path)
            renamed = True
        except (OSError, SftpTransferError) as exc:
            safe_error = scrub_string_value(str(exc))
            logger.error(
                "sftp_atomic_upload_failed",
                target_path=target_path,
                staging_path=staging_path,
                error=safe_error,
            )
            await _cleanup_staging()
            return Result.fail(
                TransientError(
                    code="SFTP_UPLOAD_FAILED",
                    message=f"Atomic SFTP upload to '{target_path}' failed: {safe_error}",
                    remediation_hint="Verify SFTP server connectivity, directory permissions, and disk quota.",
                )
            )
        except BaseException:
            if not renamed:
                cleanup_task = asyncio.create_task(_cleanup_staging())
                try:
                    await asyncio.wait_for(
                        asyncio.shield(cleanup_task),
                        timeout=self._policy.cleanup_timeout_seconds,
                    )
                except (TimeoutError, asyncio.CancelledError):
                    if not cleanup_task.done():
                        cleanup_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await cleanup_task
                    logger.error(
                        "sftp_staging_cleanup_timed_out",
                        staging_path=staging_path,
                    )
            raise

        return Result.ok(
            SftpUploadReceipt(
                remote_path=target_path,
                bytes_written=len(payload),
                payload_sha256=digest,
            )
        )
