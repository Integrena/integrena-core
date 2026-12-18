"""Low-latency Outage Management System (OMS) HTTP publisher with Two-Phase Ledger."""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Protocol

import structlog

from connections import (
    ConnectionProtocol,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    ConnectionStatus,
    ResolvedConnectionAuth,
    resolve_connection_auth,
)
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.entities.models import (
    ConnectionCategory,
    DeliverySourceRefType,
    MeterEvent,
    MeterEventCategory,
    TargetSystem,
)
from energy.workflows.gateways.ports.outbound import OutageAlertReceipt, to_delivery_failure
from http_client import (
    HttpClientPort,
    OAuth2TokenManagerPort,
)
from http_client.response_parsing import (
    build_http_status_failure,
    extract_ack_id,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
    validate_endpoint_url_format,
    validate_reserved_headers,
)
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    JsonValue,
    Result,
    TransientError,
    ValidationError,
)

logger = structlog.get_logger(__name__)

_OMS_OUTAGES_PATH = "/oms/v1/outages"
_OMS_RESERVED_EXTRA_HEADERS: frozenset[str] = frozenset(
    {
        "proxy-authorization",
        "content-type",
        "idempotency-key",
        "host",
        "content-length",
        "transfer-encoding",
    }
)


class OmsConnectionLookupPort(Protocol):
    """Minimal read port for resolving the active OMS connection from Connections storage."""

    async def list_connections(self) -> tuple[ConnectionSpec, ...]: ...


def resolve_oms_outages_endpoint(base_or_full_url: str) -> str:
    """Resolve an OMS connection base URL (e.g. ``http://host/oms/core``) to its ingest endpoint."""
    cleaned = validate_endpoint_url_format(base_or_full_url, field_name="endpoint_url").rstrip("/")
    if cleaned.endswith(_OMS_OUTAGES_PATH):
        return cleaned
    return f"{cleaned}{_OMS_OUTAGES_PATH}"


def _validate_oms_outages_batch(outages: Sequence[MeterEvent]) -> DomainError | None:
    if not outages:
        return ValidationError(
            code="EMPTY_OUTAGE_BATCH",
            message="Cannot publish an empty outage tuple to OMS.",
            remediation_hint="Provide at least one MeterEvent.",
        )
    non_outage = next(
        (o for o in outages if o.event_category is not MeterEventCategory.OUTAGE),
        None,
    )
    if non_outage is not None:
        return ValidationError(
            code="NON_OUTAGE_METER_EVENT",
            message=(
                f"Refusing to publish non-outage MeterEvent '{non_outage.id}' "
                f"(category={non_outage.event_category.value}) to OMS outages endpoint."
            ),
            remediation_hint="Filter events to MeterEventCategory.OUTAGE before publishing to OMS.",
        )
    return None


class OmsHttpPublisher:
    """Publishes real-time single-meter or feeder-grouped outage alerts to utility OMS/ADMS."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        extra_headers: Mapping[str, str] | None = None,
        resolved_auth: ResolvedConnectionAuth | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
    ) -> None:
        self._endpoint_url = validate_endpoint_url_format(endpoint_url, field_name="endpoint_url")
        self._http = http_client
        self._delivery = delivery_executor
        validated_extra: dict[str, str] = {}
        if extra_headers:
            header_err = validate_reserved_headers(
                extra_headers.items(),
                reserved_names=_OMS_RESERVED_EXTRA_HEADERS,
            )
            if header_err is not None:
                raise ValueError(header_err.message)
            validated_extra = dict(extra_headers)
        self._extra_headers = validated_extra
        self._resolved_auth = resolved_auth
        self._oauth2_tokens = oauth2_token_manager

    @property
    def target_system(self) -> str:
        return TargetSystem.OMS.value

    async def publish_outages(
        self,
        outages: tuple[MeterEvent, ...],
        *,
        idempotency_key: str,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        validation_err = _validate_oms_outages_batch(outages)
        if validation_err is not None:
            return Result.fail(validation_err)
        if len(outages) == 1:
            source_ref_type = DeliverySourceRefType.METER_EVENT
            source_ref_id = outages[0].id.strip()[:128]
        else:
            source_ref_type = DeliverySourceRefType.METER_EVENT_CLUSTER
            cleaned_cluster = cluster_ref_id.strip() if cluster_ref_id else ""
            if cleaned_cluster:
                source_ref_id = cleaned_cluster[:128]
            else:
                member_digest = hashlib.sha256(
                    ",".join(sorted(o.id for o in outages)).encode("utf-8")
                ).hexdigest()[:12]
                first_feeder = outages[0].feeder_id.strip() if outages[0].feeder_id else ""
                prefix = (first_feeder or outages[0].id.strip())[:96]
                source_ref_id = f"cluster:{prefix}:{len(outages)}:{member_digest}"[:128]

        events_list: list[JsonValue] = [
            {
                "outageId": o.id,
                "externalOutageId": o.external_event_id,
                "meterSerial": o.meter_serial,
                "eventCategory": o.event_category.value,
                "eventTypeCode": o.event_type_code,
                "servicePointId": o.service_point_id,
                "transformerId": o.transformer_id,
                "feederId": o.feeder_id,
                "hesVendor": o.hes_vendor,
                "severity": o.severity.value,
                "status": o.status.value,
                "detectedAtUtc": o.detected_at_utc.isoformat(),
            }
            for o in outages
        ]
        # Exclude volatile correlationId from the idempotency-hashed body; send it via X-Correlation-Id header.
        payload: JsonDict = {
            "clusterRefId": source_ref_id if len(outages) > 1 else None,
            "count": len(outages),
            "outages": events_list,
        }
        payload_bytes = json.dumps(payload, sort_keys=True).encode("utf-8")
        headers: dict[str, str] = {
            **self._extra_headers,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": idempotency_key,
        }
        if correlation_id:
            headers["X-Correlation-Id"] = correlation_id

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            active_headers = dict(headers)
            resp_res = await self._http.request(
                "POST",
                self._endpoint_url,
                headers=active_headers,
                content=payload_bytes,
            )
            if resp_res.is_err:
                err = resp_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                    )
                )
            snap = resp_res.unwrap()
            if (
                snap.status_code == 401
                and self._resolved_auth is not None
                and self._resolved_auth.oauth2_config is not None
                and self._resolved_auth.access_token is not None
                and self._oauth2_tokens is not None
            ):
                rot_res = await self._oauth2_tokens.refresh_if_unchanged(
                    self._resolved_auth.oauth2_config,
                    stale_access_token=self._resolved_auth.access_token,
                )
                if rot_res.is_err:
                    rot_err = rot_res.unwrap_err()
                    logger.error(
                        "oms_oauth2_token_rotation_failed",
                        connection_id=self._resolved_auth.oauth2_config.connection_id,
                        error_code=rot_err.code,
                        error=rot_err.message,
                    )
                    return Result.fail(
                        DeliveryTransportFailure(
                            error=rot_err,
                            is_retryable=is_retryable_transport_error(rot_err),
                        )
                    )
                rotated = rot_res.unwrap()
                new_auth_header = f"{rotated.token_type} {rotated.access_token}"
                active_headers["Authorization"] = new_auth_header
                self._extra_headers["Authorization"] = new_auth_header
                self._resolved_auth = ResolvedConnectionAuth(
                    headers={**self._resolved_auth.headers, "Authorization": new_auth_header},
                    oauth2_config=self._resolved_auth.oauth2_config,
                    access_token=rotated.access_token,
                )
                retry_res = await self._http.request(
                    "POST",
                    self._endpoint_url,
                    headers=active_headers,
                    content=payload_bytes,
                )
                if retry_res.is_err:
                    err = retry_res.unwrap_err()
                    return Result.fail(
                        DeliveryTransportFailure(
                            error=err,
                            is_retryable=is_retryable_transport_error(err),
                        )
                    )
                snap = retry_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                return Result.fail(
                    to_delivery_failure(
                        build_http_status_failure(
                            error_code_prefix="OMS",
                            target_label="OMS",
                            snapshot=snap,
                            resp_json=resp_json,
                        )
                    )
                )
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=snap.status_code,
                    external_ack_id=extract_ack_id(resp_json, fallback=f"oms:{source_ref_id}"),
                    response_payload_json=resp_json,
                )
            )

        receipt_res = await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=self.target_system,
                transport=DeliveryTransport.REST,
                source_ref_type=source_ref_type,
                source_ref_id=source_ref_id,
                correlation_id=correlation_id,
                record_count=len(outages),
                payload_bytes=payload_bytes,
                request_payload_json=payload,
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        return Result.ok(
            OutageAlertReceipt(
                delivery_ledger_id=receipt.delivery_ledger_id,
                idempotency_key=receipt.idempotency_key,
                target_system=self.target_system,
                published_count=len(outages),
                external_ack_id=receipt.external_ack_id,
                was_idempotent_replay=receipt.was_idempotent_replay,
            )
        )


class ConnectionBackedOmsPublisher:
    """Resolves the active OMS Connection from storage before publishing (single source of truth)."""

    def __init__(
        self,
        *,
        connection_repo: OmsConnectionLookupPort,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = True,
        cache_ttl_seconds: float = 5.0,
        monotonic_clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._connections = connection_repo
        self._http = http_client
        self._delivery = delivery_executor
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured
        self._cache_ttl_seconds = max(0.0, cache_ttl_seconds)
        self._monotonic = monotonic_clock
        self._cache_lock = asyncio.Lock()
        self._cached_connections: tuple[ConnectionSpec, ...] | None = None
        self._cache_expires_at: float = 0.0

    @property
    def target_system(self) -> str:
        return TargetSystem.OMS.value

    async def invalidate_cache(self) -> None:
        """Evict cached OMS connection metadata so credential/endpoint updates take effect immediately."""
        async with self._cache_lock:
            self._cached_connections = None
            self._cache_expires_at = 0.0

    async def _list_connections_cached(self) -> tuple[ConnectionSpec, ...]:
        if self._cache_ttl_seconds <= 0.0:
            return await self._connections.list_connections()
        now = self._monotonic()
        if self._cached_connections is not None and now < self._cache_expires_at:
            return self._cached_connections
        async with self._cache_lock:
            now = self._monotonic()
            if self._cached_connections is not None and now < self._cache_expires_at:
                return self._cached_connections
            loaded = await self._connections.list_connections()
            has_active_oms = any(
                c.category == ConnectionCategory.OMS and c.status is ConnectionStatus.ACTIVE
                for c in loaded
            )
            if has_active_oms:
                self._cached_connections = loaded
                self._cache_expires_at = self._monotonic() + self._cache_ttl_seconds
            else:
                self._cached_connections = None
                self._cache_expires_at = 0.0
            return loaded

    async def publish_outages(
        self,
        outages: tuple[MeterEvent, ...],
        *,
        idempotency_key: str,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        validation_err = _validate_oms_outages_batch(outages)
        if validation_err is not None:
            return Result.fail(validation_err)
        all_connections = await self._list_connections_cached()
        active_oms_list = [
            conn
            for conn in all_connections
            if conn.category == ConnectionCategory.OMS and conn.status is ConnectionStatus.ACTIVE
        ]
        if not active_oms_list:
            return Result.fail(
                TransientError(
                    code="OMS_CONNECTION_NOT_CONFIGURED",
                    message="No active OMS connection is configured.",
                    remediation_hint=(
                        "Create and activate a Utility OMS connection in Connections "
                        "(category=OMS, status=ACTIVE)."
                    ),
                )
            )
        if len(active_oms_list) > 1:
            slugs = ", ".join(sorted(c.slug for c in active_oms_list))
            return Result.fail(
                ConflictError(
                    code="AMBIGUOUS_OMS_CONNECTIONS",
                    message=(
                        f"Multiple active OMS connections configured ({slugs}); "
                        "refusing ambiguous outage delivery."
                    ),
                    remediation_hint="Keep exactly one ACTIVE OMS connection per Utility Cell.",
                )
            )
        active_oms = active_oms_list[0]
        if active_oms.protocol is not ConnectionProtocol.REST:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_OMS_PROTOCOL",
                    message=(
                        f"OMS connection '{active_oms.slug}' uses unsupported protocol "
                        f"'{active_oms.protocol.value}' (expected REST)."
                    ),
                    remediation_hint="Configure the Utility OMS connection with protocol=REST.",
                )
            )

        auth_res = await resolve_connection_auth(
            connection_id=active_oms.id,
            auth_type=active_oms.auth_type,
            secret_ref=active_oms.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            await self.invalidate_cache()
            return Result.fail(auth_res.unwrap_err())
        resolved_auth = auth_res.unwrap()

        try:
            endpoint_url = resolve_oms_outages_endpoint(active_oms.endpoint_url)
        except ValueError as exc:
            await self.invalidate_cache()
            return Result.fail(
                ValidationError(
                    code="INVALID_OMS_ENDPOINT_URL",
                    message=f"OMS connection '{active_oms.slug}' has an invalid endpoint_url: {exc}",
                    remediation_hint="Configure a valid HTTP(S) base URL on the OMS connection.",
                )
            )
        delegate = OmsHttpPublisher(
            endpoint_url=endpoint_url,
            http_client=self._http,
            delivery_executor=self._delivery,
            extra_headers=resolved_auth.headers,
            resolved_auth=resolved_auth,
            oauth2_token_manager=self._oauth2_tokens,
        )
        pub_res = await delegate.publish_outages(
            outages,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
            cluster_ref_id=cluster_ref_id,
        )
        if pub_res.is_err:
            await self.invalidate_cache()
        return pub_res
