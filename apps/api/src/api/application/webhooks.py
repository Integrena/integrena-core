"""HMAC-SHA256 verified inbound webhook ingestion for Connection entities."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime

import structlog

from ami import ObjectStoragePort, StorageLayer
from api.ports import ConnectionSyncOrchestratorPort
from canonical import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    ConnectionRepositoryPort,
    IdPrefix,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
    SyncTriggerType,
)
from secret_store import SecretProviderPort
from security import HmacSha256Verifier
from seedwork import (
    AuthenticationError,
    ConflictError,
    DomainError,
    JsonDict,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    generate_id,
)

logger = structlog.get_logger(__name__)


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ReceiveConnectionWebhookCommand:
    """Inbound signed webhook payload targeted at a specific Connection entity."""

    connection_id: str
    entity_id: str
    raw_body: bytes
    signature_header: str | None
    timestamp_header: str | None


@dataclass(frozen=True)
class WebhookAcceptedDto:
    """202 Accepted response for a verified inbound webhook event."""

    sync_run_id: str
    workflow_id: str
    correlation_id: str
    records_accepted: int


class ReceiveConnectionWebhookUseCase:
    """Verify HMAC-SHA256 signature, audit raw event, and start ConnectionEntitySyncWorkflow."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        object_storage: ObjectStoragePort | None = None,
        secret_provider: SecretProviderPort | None = None,
        verifier: HmacSha256Verifier | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._connections = connection_repo
        self._runs = sync_run_repo
        self._orchestrator = sync_orchestrator
        self._raw_events = raw_event_repo
        self._object_storage = object_storage
        self._secrets = secret_provider
        self._verifier = verifier or HmacSha256Verifier()
        self._clock = clock

    async def execute(
        self, cmd: ReceiveConnectionWebhookCommand
    ) -> Result[WebhookAcceptedDto, DomainError]:
        if self._connections is None or self._runs is None or self._orchestrator is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_INGESTION_UNAVAILABLE",
                    message="Webhook ingestion dependencies are not wired on this runtime.",
                    remediation_hint="Configure connection_repo, sync_run_repo, and sync_orchestrator.",
                )
            )

        conn = await self._connections.get_by_id(cmd.connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{cmd.connection_id}' was not found.",
                    remediation_hint="Verify the webhook endpoint URL.",
                )
            )
        entity = await self._connections.get_entity_by_id(cmd.entity_id)
        if entity is None or entity.connection_id != conn.id:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"Entity '{cmd.entity_id}' was not found on connection '{conn.id}'.",
                    remediation_hint="Verify the webhook entity ID.",
                )
            )
        if not entity.is_enabled or entity.sync_mode is not SyncMode.WEBHOOK:
            return Result.fail(
                ConflictError(
                    code="WEBHOOK_NOT_ENABLED",
                    message=(
                        f"Entity '{entity.source_entity_name}' is not enabled for WEBHOOK sync."
                    ),
                    remediation_hint="Enable WEBHOOK sync mode on this connection entity first.",
                )
            )

        now = self._clock().astimezone(UTC)
        if not entity.webhook_secret_ref:
            logger.error(
                "connection_webhook_secret_not_configured",
                connection_id=conn.id,
                entity_id=entity.id,
            )
            return Result.fail(
                TransientError(
                    code="WEBHOOK_SECRET_NOT_CONFIGURED",
                    message=(
                        f"Entity '{entity.source_entity_name}' has no webhook_secret_ref "
                        "configured; unauthenticated webhooks are prohibited."
                    ),
                    remediation_hint=(
                        "Configure a secret_store key in webhook_secret_ref on this entity."
                    ),
                )
            )
        if self._secrets is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_SECRET_STORE_UNAVAILABLE",
                    message="SecretProviderPort is not configured to verify webhook HMAC signature.",
                    remediation_hint="Mount webhook secrets via SecretProviderPort.",
                )
            )
        secret_res = self._secrets.get_secret(entity.webhook_secret_ref)
        if secret_res.is_err:
            logger.error(
                "connection_webhook_secret_missing",
                connection_id=conn.id,
                entity_id=entity.id,
                secret_ref=entity.webhook_secret_ref,
                error_code=secret_res.unwrap_err().code,
            )
            return Result.fail(
                TransientError(
                    code="WEBHOOK_SECRET_MISSING",
                    message="Webhook signing secret is currently unavailable.",
                    remediation_hint="Provision the referenced webhook secret in secret_store.",
                )
            )
        if not cmd.signature_header or not cmd.timestamp_header:
            return Result.fail(
                AuthenticationError(
                    code="INVALID_WEBHOOK_SIGNATURE",
                    message="Missing X-Integrena-Signature or X-Integrena-Timestamp header.",
                    remediation_hint=(
                        "Sign '{timestamp}.{raw_body}' with HMAC-SHA256 and send both headers."
                    ),
                )
            )
        try:
            ts_unix = int(cmd.timestamp_header.strip())
        except ValueError:
            return Result.fail(
                AuthenticationError(
                    code="INVALID_WEBHOOK_TIMESTAMP",
                    message="X-Integrena-Timestamp must be an integer Unix epoch.",
                    remediation_hint="Send integer UTC epoch seconds in X-Integrena-Timestamp.",
                )
            )
        verify_res = self._verifier.verify(
            secret=secret_res.unwrap().encode("utf-8"),
            payload=cmd.raw_body,
            timestamp_unix=ts_unix,
            provided_signature=cmd.signature_header,
            now_utc=now,
        )
        if verify_res.is_err:
            return Result.fail(verify_res.unwrap_err())

        if self._raw_events is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_AUDIT_STORE_UNAVAILABLE",
                    message="RawEventAuditRepositoryPort is required for webhook Claim-Check ingestion.",
                    remediation_hint="Wire raw_event_repo on ApiRuntime before accepting webhooks.",
                )
            )

        try:
            decoded = json.loads(cmd.raw_body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_PAYLOAD",
                    message=f"Webhook body must be valid UTF-8 JSON: {exc}",
                    remediation_hint="Send a JSON object or {'records': [...]} payload.",
                )
            )

        records: list[JsonDict] = []
        if isinstance(decoded, dict):
            raw_records = decoded.get("records")
            if isinstance(raw_records, list):
                records = [r for r in raw_records if isinstance(r, dict)]
            else:
                records = [decoded]
        elif isinstance(decoded, list):
            records = [r for r in decoded if isinstance(r, dict)]
        else:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_PAYLOAD",
                    message="Webhook JSON must be an object or array of objects.",
                    remediation_hint="Send a JSON record object or {'records': [...]} payload.",
                )
            )

        correlation_id = f"wh:{conn.slug}:{generate_id(IdPrefix.SYNC_RUN)}"
        digest = hashlib.sha256(cmd.raw_body).hexdigest()
        audit_payload: JsonDict = {"records": list(records)}
        audit_bytes = json.dumps(audit_payload, separators=(",", ":"), default=str).encode("utf-8")
        request_payload_json: JsonDict | None = audit_payload
        bronze_uri: str | None = None
        if (
            len(cmd.raw_body) > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES
            or len(audit_bytes) > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES
        ):
            if self._object_storage is None:
                return Result.fail(
                    TransientError(
                        code="OBJECT_STORAGE_UNAVAILABLE",
                        message=(
                            "ObjectStoragePort is required to spill webhook payloads larger than 100 KiB."
                        ),
                        remediation_hint="Wire object_storage on ApiRuntime before accepting large webhooks.",
                    )
                )
            put_res = await self._object_storage.put_partitioned(
                layer=StorageLayer.CLAIM_CHECK,
                stream_name=f"webhook-{conn.slug}",
                batch_id=correlation_id,
                data=audit_bytes,
                extension="json",
                content_type="application/json",
                partition_date_utc=now,
            )
            if put_res.is_err:
                return Result.fail(put_res.unwrap_err())
            request_payload_json = None
            bronze_uri = put_res.unwrap()

        raw_res = RawEventAudit.received(
            source_system=conn.slug,
            event_type=f"webhook.{entity.source_entity_name}",
            payload_sha256=digest,
            payload_bytes=len(cmd.raw_body),
            received_at_utc=now,
            correlation_id=correlation_id,
            http_status_code=202,
            request_payload_json=request_payload_json,
            bronze_uri=bronze_uri,
        )
        if raw_res.is_err:
            return Result.fail(raw_res.unwrap_err())
        saved_raw_res = await self._raw_events.save(raw_res.unwrap())
        if saved_raw_res.is_err:
            return Result.fail(saved_raw_res.unwrap_err())
        saved_raw = saved_raw_res.unwrap()

        run = SyncRun.queued(
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.WEBHOOK,
            correlation_id=correlation_id,
            now_utc=now,
        )
        run_res = await self._runs.save_run(run)
        if run_res.is_err:
            return Result.fail(run_res.unwrap_err())
        saved_run = run_res.unwrap()

        wf_res = await self._orchestrator.trigger_connection_entity_sync(
            connection_id=conn.id,
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.WEBHOOK.value,
            correlation_id=correlation_id,
            sync_run_id=saved_run.id,
            raw_event_audit_id=saved_raw.id,
        )
        if wf_res.is_err:
            err = wf_res.unwrap_err()
            fail_save = await self._runs.save_run(
                saved_run.mark_failed(
                    error_detail=f"{err.code}: {err.message}",
                    completed_at_utc=self._clock().astimezone(UTC),
                )
            )
            if fail_save.is_err:
                fail_err = fail_save.unwrap_err()
                logger.error(
                    "connection_webhook_run_fail_persist_error",
                    connection_id=conn.id,
                    entity_id=entity.id,
                    sync_run_id=saved_run.id,
                    error_code=fail_err.code,
                    error_message=fail_err.message,
                )
            return Result.fail(err)

        workflow_id = wf_res.unwrap()
        wf_save = await self._runs.save_run(replace(saved_run, temporal_workflow_id=workflow_id))
        if wf_save.is_err:
            save_err = wf_save.unwrap_err()
            logger.error(
                "connection_webhook_run_update_failed",
                connection_id=conn.id,
                entity_id=entity.id,
                sync_run_id=saved_run.id,
                workflow_id=workflow_id,
                error_code=save_err.code,
                error_message=save_err.message,
            )
            return Result.fail(save_err)
        logger.info(
            "connection_webhook_accepted",
            connection_id=conn.id,
            entity_id=entity.id,
            sync_run_id=saved_run.id,
            workflow_id=workflow_id,
            records_accepted=len(records),
        )
        return Result.ok(
            WebhookAcceptedDto(
                sync_run_id=saved_run.id,
                workflow_id=workflow_id,
                correlation_id=correlation_id,
                records_accepted=len(records),
            )
        )
