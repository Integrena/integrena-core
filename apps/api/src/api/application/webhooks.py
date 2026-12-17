"""Unified Inbound Webhook Ingress (DATA + COMMAND) & Webhook Endpoint Admin CQRS Use Cases."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Final

import structlog

from api.ports import (
    AuthenticatedOperator,
    ConnectionSyncOrchestratorPort,
    IngressTemporalDispatcherPort,
    OpsStorePort,
)
from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    AuditIdPrefix,
    OperatorAuditEntry,
    PlatformAuditAction,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from connections import (
    ConnectionRepositoryPort,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
    SyncTriggerType,
)
from energy_canonical import DeviceCommandRepositoryPort
from secret_store import SecretProviderPort
from security import HmacSha256Verifier, scrub_string_value
from seedwork import (
    AuthenticationError,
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
from storage import (
    ObjectStoragePort,
    StorageLayer,
)
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
    WebhookEventRoute,
    resolve_event_discriminator,
)

logger = structlog.get_logger(__name__)


class _UnsetType:
    """Sentinel distinguishing omitted optional update fields from explicit ``None``."""


UNSET: Final[_UnsetType] = _UnsetType()

_ACCOUNT_SIGNAL_NAMES: frozenset[str] = frozenset(
    {
        "payment_cleared",
        "payment_received",
        "account_payment_posted",
    }
)


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _require_aware_now(clock: Callable[[], datetime]) -> Result[datetime, DomainError]:
    now = clock()
    if now.tzinfo is None or now.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="NAIVE_TIMESTAMP",
                message="Clock returned a naive datetime; timezone-aware UTC is required.",
                remediation_hint="Provide a timezone-aware UTC clock.",
            )
        )
    return Result.ok(now.astimezone(UTC))


def _ip_in_trusted_cidrs(peer_ip: str | None, trusted_proxy_cidrs: tuple[str, ...]) -> bool:
    if not peer_ip or not trusted_proxy_cidrs:
        return False
    try:
        addr = ipaddress.ip_address(peer_ip.strip())
    except ValueError:
        return False
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    for raw_cidr in trusted_proxy_cidrs:
        try:
            net = ipaddress.ip_network(raw_cidr.strip(), strict=False)
        except ValueError:
            logger.error("invalid_trusted_proxy_cidr", cidr=raw_cidr)
            continue
        if addr.version == net.version and addr in net:
            return True
    return False


def _extract_dotted_value(body: JsonDict | None, path: str | None) -> str | None:
    """Resolve a dotted JSON key path (e.g. 'command_id' or 'data.account_number') to a string."""
    if not isinstance(body, dict) or not path:
        return None
    current: object = body
    for segment in path.split("."):
        if not isinstance(current, dict) or segment not in current:
            return None
        current = current[segment]
    if isinstance(current, str) and current.strip():
        return current.strip()
    if isinstance(current, (int, float)) and not isinstance(current, bool):
        return str(current)
    return None


def _extract_records(decoded: object) -> list[JsonDict] | None:
    if isinstance(decoded, dict):
        raw_records = decoded.get("records")
        if isinstance(raw_records, list):
            return [r for r in raw_records if isinstance(r, dict)]
        return [decoded]
    if isinstance(decoded, list):
        return [r for r in decoded if isinstance(r, dict)]
    return None


async def _append_webhook_audit(
    ops_store: OpsStorePort | None,
    *,
    operator: AuthenticatedOperator,
    action: PlatformAuditAction,
    resource_type: str,
    resource_id: str,
    reason: str,
    now: datetime,
    metadata: Mapping[str, str] | None = None,
) -> Result[None, DomainError]:
    if ops_store is None:
        return Result.fail(
            TransientError(
                code="AUDIT_STORE_UNAVAILABLE",
                message="Audit log store is unavailable; refusing unaudited webhook mutation.",
                remediation_hint="Wire OpsStorePort on ApiRuntime before mutating webhook config.",
            )
        )
    entry = OperatorAuditEntry.create(
        actor_subject=operator.subject,
        action=action,
        resource_type=resource_type,
        resource_id=resource_id,
        reason=reason,
        metadata={**operator.audit_context_metadata(), **(metadata or {})},
        created_at_utc=now,
    )
    res = await ops_store.append_audit_log(entry)
    if res.is_err:
        err = res.unwrap_err()
        logger.error(
            "webhook_admin_audit_failed",
            action=action.value,
            resource_id=resource_id,
            error_code=err.code,
            error_message=scrub_string_value(err.message),
        )
        return Result.fail(err)
    return Result.ok(None)


def _verify_endpoint_auth(
    *,
    endpoint: WebhookEndpoint,
    raw_body: bytes,
    headers: Mapping[str, str],
    now: datetime,
    secret_provider: SecretProviderPort | None,
    hmac_verifier: HmacSha256Verifier,
    peer_ip: str | None = None,
    trusted_proxy_cidrs: tuple[str, ...] = (),
) -> Result[str | None, DomainError]:
    """Verify perimeter authentication using primary secret with zero-downtime secondary fallback.

    Returns an optional deterministic replay-deduplication key (e.g. for HMAC requests).
    """
    norm_headers = {k.lower(): v for k, v in headers.items()}
    strategy = endpoint.verification_strategy

    if strategy is VerificationStrategy.MUTUAL_TLS:
        if not _ip_in_trusted_cidrs(peer_ip, trusted_proxy_cidrs):
            return Result.fail(
                AuthenticationError(
                    code="UNTRUSTED_MTLS_PROXY",
                    message="Direct TCP peer is not in trusted_proxy_cidrs for mTLS header termination.",
                    remediation_hint="Route mTLS traffic through a configured trusted ingress proxy CIDR.",
                )
            )
        verify_hdr = (
            (
                norm_headers.get("x-ssl-client-verify")
                or norm_headers.get("x-client-cert-verify")
                or ""
            )
            .strip()
            .upper()
        )
        if verify_hdr != "SUCCESS":
            return Result.fail(
                AuthenticationError(
                    code="MTLS_CLIENT_VERIFY_FAILED",
                    message="mTLS ingress proxy did not assert X-SSL-Client-Verify: SUCCESS.",
                    remediation_hint="Configure ingress proxy to verify client certificates and forward X-SSL-Client-Verify.",
                )
            )
        cert_subject = (
            norm_headers.get("x-client-cert-subject") or norm_headers.get("x-ssl-client-s-dn") or ""
        ).strip()
        expected_subject = (endpoint.allowed_mtls_subject or "").strip()
        if not cert_subject or not expected_subject:
            return Result.fail(
                AuthenticationError(
                    code="MISSING_CLIENT_CERTIFICATE",
                    message="mTLS client certificate identity header or endpoint allowlist is missing.",
                    remediation_hint="Configure allowed_mtls_subject and forward X-Client-Cert-Subject from proxy.",
                )
            )
        if not hmac.compare_digest(cert_subject, expected_subject):
            return Result.fail(
                AuthenticationError(
                    code="MTLS_SUBJECT_MISMATCH",
                    message="Presented mTLS client certificate subject does not match endpoint allowlist.",
                    remediation_hint="Verify the partner client certificate DN against allowed_mtls_subject.",
                )
            )
        return Result.ok(None)

    secret_refs = [
        ref
        for ref in (endpoint.primary_secret_ref, endpoint.secondary_secret_ref)
        if ref is not None and ref.strip()
    ]
    if not secret_refs:
        return Result.fail(
            TransientError(
                code="WEBHOOK_SECRET_NOT_CONFIGURED",
                message=f"Endpoint '{endpoint.endpoint_slug}' has no verification secret_ref configured.",
                remediation_hint="Configure primary_secret_ref on this WebhookEndpoint.",
            )
        )
    if secret_provider is None:
        return Result.fail(
            TransientError(
                code="WEBHOOK_SECRET_STORE_UNAVAILABLE",
                message="SecretProviderPort is not configured to verify inbound webhook credentials.",
                remediation_hint="Mount secrets via SecretProviderPort.",
            )
        )

    resolved_secrets: list[str] = []
    for ref in secret_refs:
        s_res = secret_provider.get_secret(ref)
        if s_res.is_ok:
            val = s_res.unwrap().strip()
            if val:
                resolved_secrets.append(val)
        else:
            err = s_res.unwrap_err()
            logger.error(
                "webhook_secret_lookup_failed",
                endpoint_slug=endpoint.endpoint_slug,
                secret_ref=ref,
                error_code=err.code,
            )
    if not resolved_secrets:
        return Result.fail(
            TransientError(
                code="WEBHOOK_SECRET_MISSING",
                message="Configured webhook verification secret(s) are currently unavailable.",
                remediation_hint="Provision the referenced secret key in secret_store.",
            )
        )

    if strategy is VerificationStrategy.HMAC_SHA256:
        sig_header = norm_headers.get("x-integrena-signature") or norm_headers.get(
            "x-webhook-signature"
        )
        ts_header = norm_headers.get("x-integrena-timestamp") or norm_headers.get(
            "x-webhook-timestamp"
        )
        if not sig_header or not ts_header:
            return Result.fail(
                AuthenticationError(
                    code="INVALID_WEBHOOK_SIGNATURE",
                    message="Missing X-Integrena-Signature or X-Integrena-Timestamp header.",
                    remediation_hint="Sign '{timestamp}.{raw_body}' with HMAC-SHA256 and send both headers.",
                )
            )
        try:
            ts_unix = int(ts_header.strip())
        except ValueError:
            return Result.fail(
                AuthenticationError(
                    code="INVALID_WEBHOOK_TIMESTAMP",
                    message="Webhook timestamp header must be an integer Unix epoch.",
                    remediation_hint="Send integer UTC epoch seconds in X-Integrena-Timestamp.",
                )
            )
        v_res = hmac_verifier.verify(
            secret=[s.encode("utf-8") for s in resolved_secrets],
            payload=raw_body,
            timestamp_unix=ts_unix,
            provided_signature=sig_header,
            now_utc=now,
        )
        if v_res.is_err:
            return Result.fail(v_res.unwrap_err())
        body_digest = hashlib.sha256(raw_body).hexdigest()
        return Result.ok(f"hmac:{ts_unix}:{body_digest}")

    if strategy is VerificationStrategy.BEARER_TOKEN:
        auth_header = (norm_headers.get("authorization") or "").strip()
        if not auth_header.lower().startswith("bearer "):
            return Result.fail(
                AuthenticationError(
                    code="INVALID_WEBHOOK_BEARER_TOKEN",
                    message="Missing Authorization: Bearer token header.",
                    remediation_hint="Provide Authorization: Bearer <token>.",
                )
            )
        provided_token = auth_header[7:].strip()
        matched = False
        for secret_val in resolved_secrets:
            if hmac.compare_digest(provided_token, secret_val):
                matched = True
        if matched:
            return Result.ok(None)
        return Result.fail(
            AuthenticationError(
                code="INVALID_WEBHOOK_BEARER_TOKEN",
                message="Provided webhook bearer token is invalid.",
                remediation_hint="Verify the bearer token matches the configured endpoint secret.",
            )
        )

    # SHARED_HEADER_SECRET
    provided_secret = (
        norm_headers.get("x-webhook-secret") or norm_headers.get("x-api-key") or ""
    ).strip()
    if not provided_secret:
        return Result.fail(
            AuthenticationError(
                code="INVALID_WEBHOOK_SECRET",
                message="Missing X-Webhook-Secret or X-API-Key header.",
                remediation_hint="Send the shared secret in X-Webhook-Secret.",
            )
        )
    matched = False
    for secret_val in resolved_secrets:
        if hmac.compare_digest(provided_secret, secret_val):
            matched = True
    if matched:
        return Result.ok(None)
    return Result.fail(
        AuthenticationError(
            code="INVALID_WEBHOOK_SECRET",
            message="Provided shared webhook secret is invalid.",
            remediation_hint="Verify X-Webhook-Secret matches the configured endpoint secret.",
        )
    )


@dataclass(frozen=True)
class ReceiveIngressWebhookCommand:
    """Universal inbound HTTP webhook payload delivered to /api/v1/ingress/{endpoint_slug}."""

    endpoint_slug: str
    raw_body: bytes
    headers: Mapping[str, str]
    query_params: Mapping[str, str]
    peer_ip: str | None = None


@dataclass(frozen=True)
class IngressAcceptedDto:
    """202 Accepted response for a verified, audited DATA or COMMAND ingress event."""

    raw_event_id: str
    correlation_id: str
    endpoint_slug: str
    event_name: str | None
    payload_semantic: PayloadSemantic
    dispatch_mode: WebhookDispatchMode
    target_ref: str
    sync_run_id: str | None = None
    workflow_id: str | None = None
    records_accepted: int = 0
    late_callback_recorded: bool = False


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
        device_command_repo: DeviceCommandRepositoryPort | None = None,
        object_storage: ObjectStoragePort | None = None,
        secret_provider: SecretProviderPort | None = None,
        verifier: HmacSha256Verifier | None = None,
        trusted_proxy_cidrs: tuple[str, ...] = (),
        allowed_command_workflows: frozenset[str] = frozenset(),
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._endpoints = webhook_endpoint_repo
        self._raw_events = raw_event_repo
        self._connections = connection_repo
        self._runs = sync_run_repo
        self._sync_orch = sync_orchestrator
        self._dispatcher = ingress_dispatcher
        self._commands = device_command_repo
        self._storage = object_storage
        self._secrets = secret_provider
        self._verifier = verifier or HmacSha256Verifier()
        self._trusted_proxy_cidrs = trusted_proxy_cidrs
        self._allowed_command_workflows = frozenset(
            wf.strip() for wf in allowed_command_workflows if wf.strip()
        )
        self._clock = clock

    async def _mark_raw_event_failed(
        self,
        raw_event: RawEventAudit,
        *,
        http_status_code: int,
        reason_code: str,
        now: datetime,
    ) -> None:
        if self._raw_events is None:
            return
        updated = replace(
            raw_event,
            status=RawEventStatus.FAILED,
            http_status_code=http_status_code,
            quarantine_reason_code=reason_code[:64],
            processed_at_utc=now,
        )
        save_res = await self._raw_events.save(updated)
        if save_res.is_err:
            logger.error(
                "raw_event_failure_status_update_failed",
                raw_event_id=raw_event.id,
                reason_code=reason_code,
                error_code=save_res.unwrap_err().code,
            )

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

        now_res = _require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        auth_res = _verify_endpoint_auth(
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
            return await self._dispatch_data_route(
                endpoint=endpoint,
                route=matched_route,
                decoded=decoded,
                saved_raw=saved_raw,
                correlation_id=correlation_id,
                event_name=event_name,
                now=now,
            )

        return await self._dispatch_command_route(
            endpoint=endpoint,
            route=matched_route,
            parsed_dict=parsed_dict,
            saved_raw=saved_raw,
            correlation_id=correlation_id,
            event_name=event_name,
            payload_digest=digest,
            now=now,
        )

    async def _dispatch_data_route(
        self,
        *,
        endpoint: WebhookEndpoint,
        route: WebhookEventRoute,
        decoded: object,
        saved_raw: RawEventAudit,
        correlation_id: str,
        event_name: str | None,
        now: datetime,
    ) -> Result[IngressAcceptedDto, DomainError]:
        if self._connections is None or self._runs is None or self._sync_orch is None:
            await self._mark_raw_event_failed(
                saved_raw,
                http_status_code=503,
                reason_code="DATA_SYNC_DISPATCH_UNAVAILABLE",
                now=now,
            )
            return Result.fail(
                TransientError(
                    code="DATA_SYNC_DISPATCH_UNAVAILABLE",
                    message="Connection sync dependencies are not wired for DATA ingress routes.",
                    remediation_hint="Wire connection_repo, sync_run_repo, and sync_orchestrator.",
                )
            )
        records = _extract_records(decoded)
        if records is None:
            await self._mark_raw_event_failed(
                saved_raw,
                http_status_code=422,
                reason_code="INVALID_WEBHOOK_PAYLOAD",
                now=now,
            )
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_PAYLOAD",
                    message="DATA ingress payload must be a JSON object or array of objects.",
                    remediation_hint="Send a JSON record object or {'records': [...]} payload.",
                )
            )
        entity = await self._connections.get_entity_by_id(route.target_ref)
        if entity is None:
            await self._mark_raw_event_failed(
                saved_raw,
                http_status_code=404,
                reason_code="CONNECTION_ENTITY_NOT_FOUND",
                now=now,
            )
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"Target sync entity '{route.target_ref}' was not found.",
                    remediation_hint="Verify the target_ref on this DATA webhook event route.",
                )
            )
        if (
            endpoint.bound_connection_id is not None
            and entity.connection_id != endpoint.bound_connection_id
        ):
            await self._mark_raw_event_failed(
                saved_raw,
                http_status_code=403,
                reason_code="ROUTE_ENTITY_CONNECTION_MISMATCH",
                now=now,
            )
            return Result.fail(
                ConflictError(
                    code="ROUTE_ENTITY_CONNECTION_MISMATCH",
                    message=(
                        f"Target sync entity '{route.target_ref}' does not belong to bound "
                        f"connection '{endpoint.bound_connection_id}'."
                    ),
                    remediation_hint="Update this DATA route to target an entity owned by the bound connection.",
                )
            )
        if not entity.is_enabled or entity.sync_mode is not SyncMode.WEBHOOK:
            await self._mark_raw_event_failed(
                saved_raw,
                http_status_code=409,
                reason_code="WEBHOOK_NOT_ENABLED",
                now=now,
            )
            return Result.fail(
                ConflictError(
                    code="WEBHOOK_NOT_ENABLED",
                    message=f"Entity '{entity.source_entity_name}' is not enabled for WEBHOOK sync.",
                    remediation_hint="Set sync_mode to WEBHOOK on the target entity.",
                )
            )
        saved_run_res = await self._runs.save_run(
            SyncRun.queued(
                connection_entity_id=entity.id,
                trigger_type=SyncTriggerType.WEBHOOK,
                correlation_id=correlation_id,
                sync_strategy=entity.sync_strategy,
                now_utc=now,
            )
        )
        if saved_run_res.is_err:
            await self._mark_raw_event_failed(
                saved_raw,
                http_status_code=503,
                reason_code=saved_run_res.unwrap_err().code,
                now=now,
            )
            return Result.fail(saved_run_res.unwrap_err())
        saved_run = saved_run_res.unwrap()

        wf_res = await self._sync_orch.trigger_connection_entity_sync(
            connection_id=entity.connection_id,
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.WEBHOOK.value,
            correlation_id=correlation_id,
            sync_run_id=saved_run.id,
            raw_event_audit_id=saved_raw.id,
            sync_strategy=entity.sync_strategy.value,
        )
        if wf_res.is_err:
            wf_err = wf_res.unwrap_err()
            await self._runs.save_run(
                saved_run.mark_failed(
                    error_detail=scrub_string_value(wf_err.message),
                    completed_at_utc=now,
                )
            )
            await self._mark_raw_event_failed(
                saved_raw,
                http_status_code=503,
                reason_code=wf_err.code,
                now=now,
            )
            return Result.fail(wf_err)
        workflow_id = wf_res.unwrap()
        upd_run_res = await self._runs.save_run(
            replace(saved_run, temporal_workflow_id=workflow_id)
        )
        if upd_run_res.is_err:
            return Result.fail(upd_run_res.unwrap_err())

        return Result.ok(
            IngressAcceptedDto(
                raw_event_id=saved_raw.id,
                correlation_id=correlation_id,
                endpoint_slug=endpoint.endpoint_slug,
                event_name=event_name,
                payload_semantic=PayloadSemantic.DATA,
                dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
                target_ref=entity.id,
                sync_run_id=saved_run.id,
                workflow_id=workflow_id,
                records_accepted=len(records),
            )
        )

    async def _dispatch_command_route(
        self,
        *,
        endpoint: WebhookEndpoint,
        route: WebhookEventRoute,
        parsed_dict: JsonDict | None,
        saved_raw: RawEventAudit,
        correlation_id: str,
        event_name: str | None,
        payload_digest: str,
        now: datetime,
    ) -> Result[IngressAcceptedDto, DomainError]:
        if self._dispatcher is None:
            await self._mark_raw_event_failed(
                saved_raw,
                http_status_code=503,
                reason_code="COMMAND_DISPATCHER_UNAVAILABLE",
                now=now,
            )
            return Result.fail(
                TransientError(
                    code="COMMAND_DISPATCHER_UNAVAILABLE",
                    message="IngressTemporalDispatcherPort is not wired for COMMAND routes.",
                    remediation_hint="Wire ingress_dispatcher on ApiRuntime.",
                )
            )

        if route.dispatch_mode is WebhookDispatchMode.START_WORKFLOW:
            if route.target_ref.strip() not in self._allowed_command_workflows:
                await self._mark_raw_event_failed(
                    saved_raw,
                    http_status_code=403,
                    reason_code="WORKFLOW_NOT_WEBHOOK_TRIGGERABLE",
                    now=now,
                )
                return Result.fail(
                    ValidationError(
                        code="WORKFLOW_NOT_WEBHOOK_TRIGGERABLE",
                        message=f"Workflow '{route.target_ref}' is not allowlisted for webhook dispatch.",
                        remediation_hint="Target an allowlisted business command workflow.",
                    )
                )
            ext_batch_id = _extract_dotted_value(
                parsed_dict, "external_batch_id"
            ) or _extract_dotted_value(parsed_dict, "batch_id")
            batch_scope_key = ext_batch_id if ext_batch_id else payload_digest
            scoped_hash = hashlib.sha256(f"{route.id}:{batch_scope_key}".encode()).hexdigest()[:32]
            wf_id = f"cmd:{endpoint.endpoint_slug}:{scoped_hash}"
            claim_check_payload: JsonDict = {
                "raw_event_id": saved_raw.id,
                "correlation_id": correlation_id,
                "endpoint_slug": endpoint.endpoint_slug,
                "event_name": event_name or route.event_pattern,
                "bronze_uri": saved_raw.bronze_uri,
            }
            extracted_policy_key = _extract_dotted_value(parsed_dict, "policy_key")
            if extracted_policy_key:
                claim_check_payload["policy_key"] = extracted_policy_key
            start_res = await self._dispatcher.start_command_workflow(
                workflow_type=route.target_ref,
                workflow_id=wf_id,
                payload=claim_check_payload,
            )
            if start_res.is_err:
                start_err = start_res.unwrap_err()
                await self._mark_raw_event_failed(
                    saved_raw,
                    http_status_code=503,
                    reason_code=start_err.code,
                    now=now,
                )
                return Result.fail(start_err)
            return Result.ok(
                IngressAcceptedDto(
                    raw_event_id=saved_raw.id,
                    correlation_id=correlation_id,
                    endpoint_slug=endpoint.endpoint_slug,
                    event_name=event_name,
                    payload_semantic=PayloadSemantic.COMMAND,
                    dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
                    target_ref=route.target_ref,
                    workflow_id=start_res.unwrap(),
                    records_accepted=1,
                )
            )

        # SIGNAL_WORKFLOW
        corr_value = _extract_dotted_value(parsed_dict, route.correlation_key_path)
        if corr_value is None:
            await self._mark_raw_event_failed(
                saved_raw,
                http_status_code=422,
                reason_code="MISSING_SIGNAL_CORRELATION_KEY",
                now=now,
            )
            return Result.fail(
                ValidationError(
                    code="MISSING_SIGNAL_CORRELATION_KEY",
                    message=(
                        f"Payload is missing required correlation_key_path "
                        f"'{route.correlation_key_path}'."
                    ),
                    remediation_hint="Include the configured correlation field in the callback JSON body.",
                )
            )

        hes_vendor_key = endpoint.endpoint_slug.replace("-", "_")
        if endpoint.bound_connection_id is not None and self._connections is not None:
            bound_conn = await self._connections.get_by_id(endpoint.bound_connection_id)
            if bound_conn is not None and bound_conn.vendor.strip():
                hes_vendor_key = bound_conn.vendor.strip().lower()

        target_workflows: list[str] = []
        matched_command_id: str | None = None
        if self._commands is not None:
            cmd_by_id = await self._commands.get_command_by_id(corr_value)
            if cmd_by_id is not None:
                if endpoint.bound_connection_id is not None:
                    if cmd_by_id.hes_connection_id != endpoint.bound_connection_id:
                        cmd_by_id = None
                elif cmd_by_id.hes_vendor != hes_vendor_key:
                    cmd_by_id = None
            if cmd_by_id is None:
                candidate = await self._commands.get_command_by_hes_command_id(
                    hes_vendor=hes_vendor_key,
                    hes_command_id=corr_value,
                )
                if candidate is not None and (
                    endpoint.bound_connection_id is None
                    or candidate.hes_connection_id == endpoint.bound_connection_id
                ):
                    cmd_by_id = candidate
            if cmd_by_id is not None:
                matched_command_id = cmd_by_id.id
                batch = await self._commands.get_batch_by_id(cmd_by_id.batch_id)
                if batch is not None and batch.temporal_workflow_id:
                    target_workflows.append(batch.temporal_workflow_id)
            elif route.target_ref.strip().lower() in _ACCOUNT_SIGNAL_NAMES:
                active_cmds = await self._commands.list_active_commands_by_account(corr_value)
                unique_batch_ids = list(dict.fromkeys(c.batch_id for c in active_cmds))
                if unique_batch_ids:
                    batches = await self._commands.get_batches_by_ids(unique_batch_ids)
                    for batch in batches:
                        if batch.temporal_workflow_id:
                            target_workflows.append(batch.temporal_workflow_id)

        if not target_workflows and matched_command_id is None:
            await self._mark_raw_event_failed(
                saved_raw,
                http_status_code=404,
                reason_code="SIGNAL_TARGET_NOT_FOUND",
                now=now,
            )
            return Result.fail(
                NotFoundError(
                    code="SIGNAL_TARGET_NOT_FOUND",
                    message=(
                        f"No active command or workflow matched correlation key '{corr_value}' "
                        f"for endpoint '{endpoint.endpoint_slug}'."
                    ),
                    remediation_hint="Verify the callback correlation key matches a dispatched command or account.",
                )
            )

        signal_payload: JsonDict = {
            "raw_event_id": saved_raw.id,
            "correlation_id": correlation_id,
            "correlation_key": corr_value,
            "endpoint_slug": endpoint.endpoint_slug,
            "event_name": event_name or route.event_pattern,
        }
        if saved_raw.bronze_uri is not None:
            signal_payload["bronze_uri"] = saved_raw.bronze_uri

        delivered_any = False
        first_wf_id: str | None = target_workflows[0] if target_workflows else None
        for wf_id in target_workflows:
            sig_res = await self._dispatcher.signal_command_workflow(
                workflow_id=wf_id,
                signal_name=route.target_ref,
                payload=signal_payload,
            )
            if sig_res.is_err:
                sig_err = sig_res.unwrap_err()
                await self._mark_raw_event_failed(
                    saved_raw,
                    http_status_code=503,
                    reason_code=sig_err.code,
                    now=now,
                )
                return Result.fail(sig_err)
            if sig_res.unwrap():
                delivered_any = True

        late_recorded = False
        if not delivered_any and matched_command_id is not None and self._commands is not None:
            late_cmd = await self._commands.get_command_by_id(matched_command_id)
            if late_cmd is not None:
                late_entry: JsonDict = {
                    "raw_event_id": saved_raw.id,
                    "correlation_id": correlation_id,
                    "received_at_utc": saved_raw.received_at_utc.isoformat(),
                }
                if saved_raw.bronze_uri is not None:
                    late_entry["bronze_uri"] = saved_raw.bronze_uri
                else:
                    late_entry["payload"] = dict(parsed_dict) if parsed_dict is not None else {}
                recorded_cmd = late_cmd.record_late_callback(late_entry)
                save_late_res = await self._commands.save_commands((recorded_cmd,))
                if save_late_res.is_err:
                    save_err = save_late_res.unwrap_err()
                    logger.error(
                        "late_command_callback_persist_failed",
                        command_id=matched_command_id,
                        endpoint_slug=endpoint.endpoint_slug,
                        raw_event_id=saved_raw.id,
                        error_code=save_err.code,
                    )
                    await self._mark_raw_event_failed(
                        saved_raw,
                        http_status_code=503,
                        reason_code=save_err.code,
                        now=now,
                    )
                    return Result.fail(save_err)
                late_recorded = True
                logger.info(
                    "late_command_callback_audited",
                    command_id=matched_command_id,
                    endpoint_slug=endpoint.endpoint_slug,
                    raw_event_id=saved_raw.id,
                )

        return Result.ok(
            IngressAcceptedDto(
                raw_event_id=saved_raw.id,
                correlation_id=correlation_id,
                endpoint_slug=endpoint.endpoint_slug,
                event_name=event_name,
                payload_semantic=PayloadSemantic.COMMAND,
                dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
                target_ref=route.target_ref,
                workflow_id=first_wf_id,
                records_accepted=1,
                late_callback_recorded=late_recorded,
            )
        )


# --- Webhook Endpoint & Route Admin Use Cases -----------------------------------------------


@dataclass(frozen=True)
class CreateWebhookEndpointCommand:
    endpoint_slug: str
    name: str
    verification_strategy: VerificationStrategy = VerificationStrategy.HMAC_SHA256
    primary_secret_ref: str | None = None
    allowed_mtls_subject: str | None = None
    description: str = ""
    bound_connection_id: str | None = None


@dataclass(frozen=True)
class UpdateWebhookEndpointCommand:
    endpoint_id: str
    name: str | None = None
    description: str | None = None
    verification_strategy: VerificationStrategy | None = None
    primary_secret_ref: str | _UnsetType | None = UNSET
    allowed_mtls_subject: str | _UnsetType | None = UNSET
    bound_connection_id: str | _UnsetType | None = UNSET
    is_active: bool | None = None


@dataclass(frozen=True)
class RotateWebhookSecretCommand:
    endpoint_id: str
    new_primary_secret_ref: str
    reason: str


@dataclass(frozen=True)
class CreateWebhookEventRouteCommand:
    endpoint_id: str
    event_pattern: str
    payload_semantic: PayloadSemantic
    dispatch_mode: WebhookDispatchMode
    target_ref: str
    correlation_key_path: str | None = None
    priority: int = 100
    is_active: bool = True


@dataclass(frozen=True)
class DeleteWebhookEventRouteCommand:
    endpoint_id: str
    route_id: str


class ListWebhookEndpointsUseCase:
    def __init__(self, *, webhook_endpoint_repo: WebhookEndpointRepositoryPort | None) -> None:
        self._repo = webhook_endpoint_repo

    async def execute(
        self, *, bound_connection_id: str | None = None
    ) -> Result[tuple[WebhookEndpoint, ...], DomainError]:
        if self._repo is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_STORE_UNAVAILABLE",
                    message="Webhook endpoint repository is not wired.",
                    remediation_hint="Configure webhook_endpoint_repo on ApiRuntime.",
                )
            )
        return Result.ok(await self._repo.list_endpoints(bound_connection_id=bound_connection_id))


class CreateWebhookEndpointUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
        self._clock = clock

    async def execute(
        self, cmd: CreateWebhookEndpointCommand, *, operator: AuthenticatedOperator
    ) -> Result[WebhookEndpoint, DomainError]:
        if self._repo is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_STORE_UNAVAILABLE",
                    message="Webhook endpoint repository is not wired.",
                    remediation_hint="Configure webhook_endpoint_repo on ApiRuntime.",
                )
            )
        now_res = _require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        ep_res = WebhookEndpoint.create(
            endpoint_slug=cmd.endpoint_slug,
            name=cmd.name,
            verification_strategy=cmd.verification_strategy,
            primary_secret_ref=cmd.primary_secret_ref,
            allowed_mtls_subject=cmd.allowed_mtls_subject,
            description=cmd.description,
            bound_connection_id=cmd.bound_connection_id,
            now_utc=now,
        )
        if ep_res.is_err:
            return Result.fail(ep_res.unwrap_err())
        candidate = ep_res.unwrap()
        existing_slug = await self._repo.get_by_slug(candidate.endpoint_slug)
        if existing_slug is not None:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_WEBHOOK_ENDPOINT_SLUG",
                    message=f"Webhook endpoint slug '{candidate.endpoint_slug}' already exists.",
                    remediation_hint="Choose a unique endpoint_slug or update the existing endpoint.",
                )
            )
        audit_res = await _append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_ENDPOINT_CREATE,
            resource_type="webhook_endpoint",
            resource_id=candidate.id,
            reason=f"Created webhook ingress endpoint '{candidate.endpoint_slug}'",
            now=now,
            metadata={"endpoint_slug": candidate.endpoint_slug},
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        saved_res = await self._repo.save_endpoint(candidate)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())


class UpdateWebhookEndpointUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
        self._clock = clock

    async def execute(
        self, cmd: UpdateWebhookEndpointCommand, *, operator: AuthenticatedOperator
    ) -> Result[WebhookEndpoint, DomainError]:
        if self._repo is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_STORE_UNAVAILABLE",
                    message="Webhook endpoint repository is not wired.",
                    remediation_hint="Configure webhook_endpoint_repo on ApiRuntime.",
                )
            )
        existing = await self._repo.get_by_id(cmd.endpoint_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{cmd.endpoint_id}' was not found.",
                    remediation_hint="Verify the webhook endpoint ID.",
                )
            )
        now = self._clock().astimezone(UTC)
        upd_kwargs_primary = (
            existing.primary_secret_ref
            if isinstance(cmd.primary_secret_ref, _UnsetType)
            else cmd.primary_secret_ref
        )
        upd_kwargs_mtls = (
            existing.allowed_mtls_subject
            if isinstance(cmd.allowed_mtls_subject, _UnsetType)
            else cmd.allowed_mtls_subject
        )
        upd_kwargs_bound = (
            existing.bound_connection_id
            if isinstance(cmd.bound_connection_id, _UnsetType)
            else cmd.bound_connection_id
        )
        upd_res = existing.with_updates(
            name=cmd.name,
            description=cmd.description,
            verification_strategy=cmd.verification_strategy,
            primary_secret_ref=upd_kwargs_primary,
            allowed_mtls_subject=upd_kwargs_mtls,
            bound_connection_id=upd_kwargs_bound,
            is_active=cmd.is_active,
            now_utc=now,
        )
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        updated_ep = upd_res.unwrap()
        audit_res = await _append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_ENDPOINT_UPDATE,
            resource_type="webhook_endpoint",
            resource_id=updated_ep.id,
            reason=f"Updated webhook ingress endpoint '{updated_ep.endpoint_slug}'",
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        saved_res = await self._repo.save_endpoint(updated_ep)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())


class RotateWebhookSecretUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
        self._clock = clock

    async def execute(
        self, cmd: RotateWebhookSecretCommand, *, operator: AuthenticatedOperator
    ) -> Result[WebhookEndpoint, DomainError]:
        if self._repo is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_STORE_UNAVAILABLE",
                    message="Webhook endpoint repository is not wired.",
                    remediation_hint="Configure webhook_endpoint_repo on ApiRuntime.",
                )
            )
        clean_reason = cmd.reason.strip()
        if not clean_reason:
            return Result.fail(
                ValidationError(
                    code="INVALID_ROTATION_REASON",
                    message="A non-empty audit reason is required to rotate webhook secrets.",
                    remediation_hint="Provide an explanation or ticket reference in 'reason'.",
                )
            )
        existing = await self._repo.get_by_id(cmd.endpoint_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{cmd.endpoint_id}' was not found.",
                    remediation_hint="Verify the webhook endpoint ID.",
                )
            )
        now = self._clock().astimezone(UTC)
        rot_res = existing.rotate_secret(cmd.new_primary_secret_ref, now_utc=now)
        if rot_res.is_err:
            return Result.fail(rot_res.unwrap_err())
        rotated_ep = rot_res.unwrap()
        audit_res = await _append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_SECRET_ROTATE,
            resource_type="webhook_endpoint",
            resource_id=rotated_ep.id,
            reason=clean_reason,
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        saved_res = await self._repo.save_endpoint(rotated_ep)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())


class DeleteWebhookEndpointUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
        self._clock = clock

    async def execute(
        self, endpoint_id: str, *, operator: AuthenticatedOperator
    ) -> Result[None, DomainError]:
        if self._repo is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_STORE_UNAVAILABLE",
                    message="Webhook endpoint repository is not wired.",
                    remediation_hint="Configure webhook_endpoint_repo on ApiRuntime.",
                )
            )
        existing = await self._repo.get_by_id(endpoint_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{endpoint_id}' was not found.",
                    remediation_hint="Verify the webhook endpoint ID.",
                )
            )
        audit_res = await _append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_ENDPOINT_DELETE,
            resource_type="webhook_endpoint",
            resource_id=existing.id,
            reason=f"Deleted webhook ingress endpoint '{existing.endpoint_slug}'",
            now=self._clock().astimezone(UTC),
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        del_res = await self._repo.delete_endpoint(existing.id)
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        return Result.ok(None)


class CreateWebhookEventRouteUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        connection_repo: ConnectionRepositoryPort | None = None,
        ops_store: OpsStorePort | None = None,
        allowed_command_workflows: frozenset[str] = frozenset(),
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._connections = connection_repo
        self._ops = ops_store
        self._allowed_command_workflows = frozenset(
            wf.strip() for wf in allowed_command_workflows if wf.strip()
        )
        self._clock = clock

    async def execute(
        self, cmd: CreateWebhookEventRouteCommand, *, operator: AuthenticatedOperator
    ) -> Result[WebhookEventRoute, DomainError]:
        if self._repo is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_STORE_UNAVAILABLE",
                    message="Webhook endpoint repository is not wired.",
                    remediation_hint="Configure webhook_endpoint_repo on ApiRuntime.",
                )
            )
        now_res = _require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        endpoint = await self._repo.get_by_id(cmd.endpoint_id)
        if endpoint is None:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{cmd.endpoint_id}' was not found.",
                    remediation_hint="Provision the WebhookEndpoint before adding event routes.",
                )
            )
        if cmd.dispatch_mode is WebhookDispatchMode.START_WORKFLOW:
            if cmd.target_ref.strip() not in self._allowed_command_workflows:
                return Result.fail(
                    ValidationError(
                        code="WORKFLOW_NOT_WEBHOOK_TRIGGERABLE",
                        message=(
                            f"Workflow '{cmd.target_ref}' is not allowlisted for webhook "
                            "START_WORKFLOW dispatch."
                        ),
                        remediation_hint="Select an allowlisted business command workflow.",
                    )
                )
        elif (
            cmd.dispatch_mode is WebhookDispatchMode.SYNC_ENTITY
            and endpoint.bound_connection_id is not None
            and self._connections is not None
        ):
            entity = await self._connections.get_entity_by_id(cmd.target_ref.strip())
            if entity is None or entity.connection_id != endpoint.bound_connection_id:
                return Result.fail(
                    ValidationError(
                        code="ROUTE_ENTITY_CONNECTION_MISMATCH",
                        message=(
                            "SYNC_ENTITY route target_ref must belong to the endpoint's "
                            f"bound connection '{endpoint.bound_connection_id}'."
                        ),
                        remediation_hint="Select a subscribed entity belonging to the bound connection.",
                    )
                )
        route_res = WebhookEventRoute.create(
            endpoint_id=cmd.endpoint_id,
            event_pattern=cmd.event_pattern,
            payload_semantic=cmd.payload_semantic,
            dispatch_mode=cmd.dispatch_mode,
            target_ref=cmd.target_ref,
            correlation_key_path=cmd.correlation_key_path,
            priority=cmd.priority,
            is_active=cmd.is_active,
            now_utc=now,
        )
        if route_res.is_err:
            return Result.fail(route_res.unwrap_err())
        candidate_route = route_res.unwrap()
        audit_res = await _append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_ROUTE_CREATE,
            resource_type="webhook_event_route",
            resource_id=candidate_route.id,
            reason=(
                f"Added {candidate_route.payload_semantic.value}/{candidate_route.dispatch_mode.value} route "
                f"'{candidate_route.event_pattern}' -> '{candidate_route.target_ref}'"
            ),
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        saved_res = await self._repo.save_route(candidate_route)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())


class DeleteWebhookEventRouteUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
        self._clock = clock

    async def execute(
        self, cmd: DeleteWebhookEventRouteCommand, *, operator: AuthenticatedOperator
    ) -> Result[None, DomainError]:
        if self._repo is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_STORE_UNAVAILABLE",
                    message="Webhook endpoint repository is not wired.",
                    remediation_hint="Configure webhook_endpoint_repo on ApiRuntime.",
                )
            )
        ep = await self._repo.get_by_id(cmd.endpoint_id)
        if ep is None or not any(r.id == cmd.route_id.strip() for r in ep.event_routes):
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ROUTE_NOT_FOUND",
                    message=(
                        f"Webhook event route '{cmd.route_id}' was not found on endpoint "
                        f"'{cmd.endpoint_id}'."
                    ),
                    remediation_hint="Verify both endpoint_id and route_id.",
                )
            )
        audit_res = await _append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_ROUTE_DELETE,
            resource_type="webhook_event_route",
            resource_id=cmd.route_id.strip(),
            reason=f"Deleted webhook event route '{cmd.route_id.strip()}' on endpoint '{ep.endpoint_slug}'",
            now=self._clock().astimezone(UTC),
            metadata={"endpoint_id": ep.id},
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        del_res = await self._repo.delete_route(
            endpoint_id=cmd.endpoint_id,
            route_id=cmd.route_id,
        )
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        if not del_res.unwrap():
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ROUTE_NOT_FOUND",
                    message=f"Webhook event route '{cmd.route_id}' was not found.",
                    remediation_hint="Verify the route ID.",
                )
            )
        return Result.ok(None)
