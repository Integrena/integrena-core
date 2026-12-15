"""Shared HMAC-SHA256 signed webhook dispatcher for CIS, GIS, and EAM simulators."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime

import structlog

from security import HmacSha256Signer
from seedwork import DomainError, JsonDict, Result
from simulators.common.ports import WebhookDeliveryReceipt, WebhookTransportPort

logger = structlog.get_logger(__name__)


class SignedWebhookDispatcher:
    """Signs canonical ``{"records": [...]}`` payloads with HMAC-SHA256 and delivers via port."""

    def __init__(self, *, signer: HmacSha256Signer | None = None) -> None:
        self._signer = signer or HmacSha256Signer()

    async def dispatch(
        self,
        *,
        component_id: str,
        transport: WebhookTransportPort | None,
        target_url: str | None,
        secret: str | None,
        records: Sequence[JsonDict],
        now_utc: datetime,
    ) -> Result[WebhookDeliveryReceipt | None, DomainError]:
        """Sign and send records if transport/target/secret are configured; never logs secrets."""
        if transport is None or not target_url or not secret or not records:
            return Result.ok(None)
        ts_unix = int(now_utc.astimezone(UTC).timestamp())
        body_bytes = json.dumps({"records": list(records)}, separators=(",", ":")).encode("utf-8")
        sign_res = self._signer.sign(
            secret=secret.encode("utf-8"),
            payload=body_bytes,
            timestamp_unix=ts_unix,
        )
        if sign_res.is_err:
            err = sign_res.unwrap_err()
            logger.error(
                "sim_webhook_sign_failed",
                component_id=component_id,
                error_code=err.code,
            )
            return Result.fail(err)

        send_res = await transport.send_webhook(
            url=target_url,
            body_bytes=body_bytes,
            headers={
                "Content-Type": "application/json",
                "X-Integrena-Timestamp": str(ts_unix),
                "X-Integrena-Signature": f"sha256={sign_res.unwrap()}",
            },
            record_count=len(records),
        )
        if send_res.is_err:
            err = send_res.unwrap_err()
            logger.error(
                "sim_webhook_delivery_failed",
                component_id=component_id,
                error_code=err.code,
            )
            return Result.fail(err)
        return Result.ok(send_res.unwrap())
