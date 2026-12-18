"""Co-located CQRS command and use case for the Unified Passive Webhook Ingress Gateway."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime

import structlog

from api.application.webhooks._dispatch_command import dispatch_command_route
from api.application.webhooks._dispatch_data import dispatch_data_route
from api.application.webhooks._shared import require_aware_now, utc_now
from api.application.webhooks.auth import verify_endpoint_auth
from api.application.webhooks.responses import IngressAcceptedDto
from api.ports import ConnectionSyncOrchestratorPort, IngressTemporalDispatcherPort
from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    AuditIdPrefix,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from connections import ConnectionRepositoryPort, SyncRunRepositoryPort
from http_api import CommandCorrelationResolverPort
from secret_store import SecretProviderPort
from security import HmacSha256Verifier
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    JsonValue,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    generate_id,
)
from storage import ObjectStoragePort, StorageLayer
from webhooks import (
    PayloadSemantic,
    WebhookEndpointRepositoryPort,
    resolve_event_discriminator,
)

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class ReceiveIngressWebhookCommand:
    """Universal inbound HTTP webhook payload delivered to /api/v1/ingress/{endpoint_slug}."""

    endpoint_slug: str
    raw_body: bytes
    headers: Mapping[str, str]
    query_params: Mapping[str, str]
    peer_ip: str | None = None


class ReceiveIngressWebhookUseCase:
    """Universal Layer-1 Ingress Gateway: Verify -> Audit -> 3-Tier Discriminate -> DATA/COMMAND Fork."""

    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        raw_event_repo: RawEventAuditRepositoryPort | None,
        connection_repo: ConnectionRepositoryPort | None = None,
        sync_run_repo: SyncRunRepositoryPort | None = None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None = None,
        ingress_dispatcher: IngressTemporalDispatcherPort | None = None,
        command_correlation_resolver: CommandCorrelationResolverPort | None = None,
        object_storage: ObjectStoragePort | None = None,
        secret_provider: SecretProviderPort | None = None,
        verifier: HmacSha256Verifier | None = None,
        trusted_proxy_cidrs: tuple[str, ...] = (),
        allowed_command_workflows: frozenset[str] = frozenset(),
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._endpoints = webhook_endpoint_repo
        self._raw_events = raw_event_repo
        self._connections = connection_repo
        self._runs = sync_run_repo
        self._sync_orch = sync_orchestrator
        self._dispatcher = ingress_dispatcher
        self._command_correlation_resolver = command_correlation_resolver
        self._storage = object_storage
        self._secrets = secret_provider
        self._verifier = verifier or HmacSha256Verifier()
        self._trusted_proxy_cidrs = trusted_proxy_cidrs
        self._allowed_command_workflows = frozenset(
            wf.strip() for wf in allowed_command_workflows if wf.strip()
        )
        self._clock = clock

    async def execute(
        self, cmd: ReceiveIngressWebhookCommand
    ) -> Result[IngressAcceptedDto, DomainError]:
        if self._endpoints is None or self._raw_events is None:
            return Result.fail(
                TransientError(
                    code="INGRESS_GATEWAY_UNAVAILABLE",
                    message="Unified ingress dependencies are not wired on this API runtime.",
                    remediation_hint="Wire webhook_endpoint_repo and raw_event_repo on ApiRuntime.",
                )
            )

        slug = cmd.endpoint_slug.strip().lower()
        endpoint = await self._endpoints.get_by_slug(slug)
        if endpoint is None:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Ingress endpoint '{slug}' does not exist.",
                    remediation_hint="Verify the ingress endpoint slug in Connections.",
                )
            )
        if not endpoint.is_active:
            return Result.fail(
                ConflictError(
                    code="WEBHOOK_ENDPOINT_INACTIVE",
                    message=f"Ingress endpoint '{slug}' is deactivated.",
                    remediation_hint="Re-activate the endpoint before sending webhook traffic.",
                )
            )

        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        auth_res = verify_endpoint_auth(
            endpoint=endpoint,
            raw_body=cmd.raw_body,
            headers=cmd.headers,
            now=now,
            secret_provider=self._secrets,
            hmac_verifier=self._verifier,
            peer_ip=cmd.peer_ip,
            trusted_proxy_cidrs=self._trusted_proxy_cidrs,
        )
        if auth_res.is_err:
            auth_err = auth_res.unwrap_err()
            logger.error(
                "webhook_auth_rejected",
                endpoint_slug=endpoint.endpoint_slug,
                strategy=endpoint.verification_strategy.value,
                error_code=auth_err.code,
                peer_ip=cmd.peer_ip,
            )
            return Result.fail(auth_err)
        hmac_dedup_key = auth_res.unwrap()

        try:
            decoded: object = json.loads(cmd.raw_body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_PAYLOAD",
                    message=f"Ingress webhook body must be valid UTF-8 JSON: {exc}",
                    remediation_hint="Send a valid UTF-8 JSON object or array payload.",
                )
            )

        parsed_dict: JsonDict | None = decoded if isinstance(decoded, dict) else None
        event_name = resolve_event_discriminator(
            headers=cmd.headers,
            parsed_body=parsed_dict,
            query_params=cmd.query_params,
        )
        matched_route = endpoint.match_route(event_name)
        resolved_event_type = event_name or "*"

        norm_headers = {k.lower(): v for k, v in cmd.headers.items()}
        explicit_dedup = (
            norm_headers.get("x-idempotency-key")
            or norm_headers.get("idempotency-key")
            or norm_headers.get("x-delivery-id")
            or ""
        ).strip()
        if hmac_dedup_key is not None:
            existing_hmac = await self._raw_events.get_by_source_and_dedup_key(
                source_system=endpoint.endpoint_slug,
                external_dedup_key=hmac_dedup_key[:256],
            )
            if existing_hmac is not None:
                logger.error(
                    "webhook_hmac_replay_rejected",
                    endpoint_slug=endpoint.endpoint_slug,
                    peer_ip=cmd.peer_ip,
                )
                return Result.fail(
                    ConflictError(
                        code="DUPLICATE_WEBHOOK_DELIVERY",
                        message="Captured HMAC webhook delivery was already processed.",
                        remediation_hint="Generate a fresh timestamp and signature for distinct deliveries.",
                    )
                )
        elif explicit_dedup:
            existing_dup = await self._raw_events.get_by_dedup_key(
                source_system=endpoint.endpoint_slug,
                event_type=resolved_event_type,
                external_dedup_key=explicit_dedup[:256],
            )
            if existing_dup is not None:
                return Result.fail(
                    ConflictError(
                        code="DUPLICATE_WEBHOOK_DELIVERY",
                        message=(
                            f"Webhook delivery with deduplication key '{explicit_dedup[:64]}' "
                            "was already received."
                        ),
                        remediation_hint="Use a unique timestamp or Idempotency-Key for distinct deliveries.",
                    )
                )
        external_dedup_key = (hmac_dedup_key or explicit_dedup or "")[:256] or None

        correlation_id = (
            f"ing:{endpoint.endpoint_slug}:{generate_id(AuditIdPrefix.RAW_EVENT_AUDIT)}"
        )
        digest = hashlib.sha256(cmd.raw_body).hexdigest()
        audit_payload: JsonDict
        if parsed_dict is not None:
            audit_payload = dict(parsed_dict)
        elif isinstance(decoded, list):
            raw_list_items: list[JsonValue] = list(decoded)
            audit_payload = {"records": raw_list_items}
        else:
            audit_payload = {"value": str(decoded)}
        request_payload_json: JsonDict | None = audit_payload
        bronze_uri: str | None = None
        if len(cmd.raw_body) > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES:
            if self._storage is None:
                return Result.fail(
                    TransientError(
                        code="INGRESS_OBJECT_STORAGE_UNAVAILABLE",
                        message="ObjectStoragePort is required to spill ingress payloads > 100 KiB.",
                        remediation_hint="Configure object_storage on ApiRuntime.",
                    )
                )
            spill_res = await self._storage.put_partitioned(
                layer=StorageLayer.BRONZE,
                stream_name=f"ingress-{endpoint.endpoint_slug}",
                batch_id=correlation_id,
                data=cmd.raw_body,
                extension="json",
                content_type="application/json",
                partition_date_utc=now,
            )
            if spill_res.is_err:
                return Result.fail(spill_res.unwrap_err())
            bronze_uri = spill_res.unwrap()
            request_payload_json = None

        raw_status = (
            RawEventStatus.RECEIVED
            if matched_route is not None
            else RawEventStatus.REJECTED_UNMAPPED_ROUTE
        )
        raw_event_res = RawEventAudit.received(
            source_system=endpoint.endpoint_slug,
            event_type=resolved_event_type,
            external_dedup_key=external_dedup_key,
            payload_sha256=digest,
            payload_bytes=len(cmd.raw_body),
            correlation_id=correlation_id,
            http_status_code=202 if matched_route is not None else 422,
            request_payload_json=request_payload_json,
            bronze_uri=bronze_uri,
            received_at_utc=now,
        )
        if raw_event_res.is_err:
            return Result.fail(raw_event_res.unwrap_err())
        raw_event = raw_event_res.unwrap()
        if raw_status is RawEventStatus.REJECTED_UNMAPPED_ROUTE:
            rej_res = raw_event.mark_rejected_unmapped_route(
                processed_at_utc=now,
                http_status_code=422,
                response_payload_json={
                    "error": "UNMAPPED_EVENT_ROUTE",
                    "eventName": event_name or "(none)",
                },
            )
            if rej_res.is_err:
                return Result.fail(rej_res.unwrap_err())
            raw_event = rej_res.unwrap()
        saved_raw_res = await self._raw_events.save(raw_event)
        if saved_raw_res.is_err:
            return Result.fail(saved_raw_res.unwrap_err())
        saved_raw = saved_raw_res.unwrap()

        if matched_route is None:
            return Result.fail(
                ValidationError(
                    code="UNMAPPED_EVENT_ROUTE",
                    message=(
                        f"Event discriminator '{event_name or '(none)'}' has no active route on "
                        f"endpoint '{endpoint.endpoint_slug}'."
                    ),
                    remediation_hint=(
                        "Add a WebhookEventRoute matching this event or configure a '*' wildcard route."
                    ),
                )
            )

        if matched_route.payload_semantic is PayloadSemantic.DATA:
            return await dispatch_data_route(
                raw_event_repo=self._raw_events,
                connection_repo=self._connections,
                sync_run_repo=self._runs,
                sync_orchestrator=self._sync_orch,
                endpoint=endpoint,
                route=matched_route,
                decoded=decoded,
                saved_raw=saved_raw,
                correlation_id=correlation_id,
                event_name=event_name,
                now=now,
            )

        return await dispatch_command_route(
            raw_event_repo=self._raw_events,
            connection_repo=self._connections,
            ingress_dispatcher=self._dispatcher,
            command_correlation_resolver=self._command_correlation_resolver,
            allowed_command_workflows=self._allowed_command_workflows,
            endpoint=endpoint,
            route=matched_route,
            parsed_dict=parsed_dict,
            saved_raw=saved_raw,
            correlation_id=correlation_id,
            event_name=event_name,
            payload_digest=digest,
            now=now,
        )
