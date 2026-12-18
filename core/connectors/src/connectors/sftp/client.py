"""Atomic SFTP file-drop connector client using unique .tmp -> rename via SftpTransferPort."""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import json
import posixpath
import re

from connectors.contracts import (
    ConnectorClientPort,
    WireBatchDispatchRequest,
    WireEntityPage,
    WireOperationReceipt,
    WireOperationRequest,
)
from connectors.runtime.context import ConnectorClientBuildContext, to_delivery_failure
from connectors.runtime.headers import ensure_aware_utc
from delivery_ledger.domain import (
    DeliveryExecutionRequest,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from seedwork import DomainError, Result, TransientError, ValidationError
from sftp.ports import SftpTransferError

_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")


def _safe_remote_filename(raw_name: str) -> Result[str, DomainError]:
    clean = raw_name.strip().lstrip("/")
    if (
        not clean
        or "\\" in clean
        or _CONTROL_CHAR_RE.search(clean) is not None
        or ".." in clean.split("/")
    ):
        return Result.fail(
            ValidationError(
                code="INVALID_SFTP_REMOTE_PATH",
                message=f"Unsafe SFTP remote path '{raw_name}'.",
                remediation_hint=(
                    "Provide a clean relative POSIX filename without '..' or control characters."
                ),
            )
        )
    normalized = posixpath.normpath(clean)
    if (
        not normalized
        or normalized in (".", "..")
        or normalized.startswith("/")
        or normalized.startswith("../")
    ):
        return Result.fail(
            ValidationError(
                code="INVALID_SFTP_REMOTE_PATH",
                message=f"Unsafe SFTP remote path '{raw_name}'.",
                remediation_hint="Provide a non-directory relative POSIX filename.",
            )
        )
    return Result.ok(normalized)


class SftpConnectorClient:
    """Atomic SFTP batch upload client implementing ``ConnectorClientPort``."""

    def __init__(self, *, ctx: ConnectorClientBuildContext) -> None:
        self._ctx = ctx

    @property
    def vendor(self) -> str:
        return "sftp"

    async def check_connection(self) -> Result[str, DomainError]:
        if self._ctx.sftp_transfer is None:
            return Result.fail(
                ValidationError(
                    code="SFTP_TRANSFER_UNAVAILABLE",
                    message="SftpTransferPort is not configured on ConnectorClientBuildContext.",
                    remediation_hint="Inject SftpTransferPort into ConnectorClientRegistry.",
                )
            )
        return Result.ok(f"SFTP READY ({self._ctx.connection.endpoint_url})")

    async def fetch_entity_page(
        self,
        entity_name: str,
        *,
        cursor: str | None = None,
        page_size: int = 100,
    ) -> Result[WireEntityPage, DomainError]:
        _ = (entity_name, cursor, page_size)
        return Result.fail(
            ValidationError(
                code="SFTP_ENTITY_PAGINATION_UNSUPPORTED",
                message="SFTP connector does not support REST entity pagination.",
                remediation_hint="Use file-drop batch delivery or streaming file ingestion.",
            )
        )

    async def _atomic_upload(
        self,
        *,
        final_path: str,
        payload_bytes: bytes,
        idempotency_key: str,
    ) -> Result[str, DomainError]:
        transfer = self._ctx.sftp_transfer
        if transfer is None:
            return Result.fail(
                ValidationError(
                    code="SFTP_TRANSFER_UNAVAILABLE",
                    message="SftpTransferPort is required for SFTP uploads.",
                    remediation_hint="Inject SftpTransferPort into ConnectorClientRegistry.",
                )
            )
        nonce = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:12]
        tmp_path = f"{final_path}.{nonce}.tmp"
        try:
            await transfer.write_bytes(tmp_path, payload_bytes)
            await transfer.rename(tmp_path, final_path)
        except SftpTransferError as exc:
            with contextlib.suppress(SftpTransferError):
                await transfer.remove(tmp_path)
            return Result.fail(
                TransientError(
                    code="SFTP_UPLOAD_FAILED",
                    message=f"SFTP upload to '{final_path}' failed: {exc}",
                    remediation_hint="Verify SFTP server connectivity and write permissions.",
                )
            )
        return Result.ok(final_path)

    async def execute_operation(
        self, request: WireOperationRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        if self._ctx.sftp_transfer is None:
            return Result.fail(
                ValidationError(
                    code="SFTP_TRANSFER_UNAVAILABLE",
                    message="SftpTransferPort is required for SFTP uploads.",
                    remediation_hint="Inject SftpTransferPort into ConnectorClientRegistry.",
                )
            )
        target_name = (
            request.endpoint_path or f"{request.operation_name}-{request.source_ref_id}.json"
        )
        path_res = _safe_remote_filename(target_name)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        final_path = path_res.unwrap()
        payload_bytes = json.dumps(request.payload, sort_keys=True).encode("utf-8")

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            upload_res = await self._atomic_upload(
                final_path=final_path,
                payload_bytes=payload_bytes,
                idempotency_key=request.idempotency_key,
            )
            if upload_res.is_err:
                return Result.fail(to_delivery_failure(upload_res.unwrap_err()))
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=201,
                    external_ack_id=upload_res.unwrap(),
                    response_payload_json={"remote_path": final_path},
                )
            )

        receipt_res = await self._ctx.delivery_executor.execute(
            DeliveryExecutionRequest(
                idempotency_key=request.idempotency_key,
                target_system=self.vendor,
                transport=DeliveryTransport.SFTP,
                source_ref_type=request.source_ref_type,
                source_ref_id=request.source_ref_id,
                correlation_id=request.correlation_id,
                record_count=request.record_count,
                payload_bytes=payload_bytes,
                request_payload_json={"remote_path": final_path},
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        return Result.ok(
            WireOperationReceipt(
                vendor=self.vendor,
                external_id=receipt.external_ack_id or final_path,
                accepted_at_utc=receipt.delivered_at_utc or ensure_aware_utc(self._ctx.clock),
                http_status_code=receipt.http_status_code or 201,
                delivery_ledger_id=receipt.delivery_ledger_id,
                response_payload=dict(receipt.response_payload_json or {}),
            )
        )

    async def deliver_batch(
        self, request: WireBatchDispatchRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        if self._ctx.sftp_transfer is None:
            return Result.fail(
                ValidationError(
                    code="SFTP_TRANSFER_UNAVAILABLE",
                    message="SftpTransferPort is required for SFTP uploads.",
                    remediation_hint="Inject SftpTransferPort into ConnectorClientRegistry.",
                )
            )
        actual_sha = hashlib.sha256(request.payload_bytes).hexdigest()
        if not hmac.compare_digest(actual_sha, request.payload_sha256.strip().lower()):
            return Result.fail(
                ValidationError(
                    code="BATCH_PAYLOAD_DIGEST_MISMATCH",
                    message=f"Batch '{request.batch_id}' SHA-256 digest mismatch.",
                    remediation_hint="Recompute payload_sha256 over the exact payload bytes.",
                )
            )
        remote_name = str(
            request.metadata.get("remote_path", f"{request.batch_id}.{request.format_name}")
        )
        path_res = _safe_remote_filename(remote_name)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        final_path = path_res.unwrap()

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            upload_res = await self._atomic_upload(
                final_path=final_path,
                payload_bytes=request.payload_bytes,
                idempotency_key=request.idempotency_key,
            )
            if upload_res.is_err:
                return Result.fail(to_delivery_failure(upload_res.unwrap_err()))
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=201,
                    external_ack_id=upload_res.unwrap(),
                    response_payload_json={"remote_path": final_path, "batch_id": request.batch_id},
                )
            )

        receipt_res = await self._ctx.delivery_executor.execute(
            DeliveryExecutionRequest(
                idempotency_key=request.idempotency_key,
                target_system=self.vendor,
                transport=DeliveryTransport.SFTP,
                source_ref_type=request.source_ref_type,
                source_ref_id=request.source_ref_id,
                correlation_id=request.correlation_id,
                record_count=request.record_count,
                payload_bytes=request.payload_bytes,
                request_payload_json={"remote_path": final_path, "batch_id": request.batch_id},
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        return Result.ok(
            WireOperationReceipt(
                vendor=self.vendor,
                external_id=receipt.external_ack_id or final_path,
                accepted_at_utc=receipt.delivered_at_utc or ensure_aware_utc(self._ctx.clock),
                http_status_code=receipt.http_status_code or 201,
                delivery_ledger_id=receipt.delivery_ledger_id,
                response_payload=dict(receipt.response_payload_json or {}),
            )
        )


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.sftp.manifest``."""
    return Result.ok(SftpConnectorClient(ctx=ctx))


__all__ = ["SftpConnectorClient", "build_client"]
