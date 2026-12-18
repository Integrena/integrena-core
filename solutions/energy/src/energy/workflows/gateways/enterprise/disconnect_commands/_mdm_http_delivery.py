"""HTTP/Webhook transport handler for MDM command callback delivery."""

from __future__ import annotations

import structlog

from connections import (
    ConnectionProtocol,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    ConnectionStatus,
    resolve_connection_auth,
)
from delivery_ledger import DeliveryExecutorPort, DeliveryReceipt
from energy.entities.models import (
    ConnectionCategory,
    DeviceCommandBatch,
)
from energy.workflows.gateways.enterprise.disconnect_commands._mdm_payload import normalized_origin
from energy.workflows.gateways.enterprise.disconnect_commands._shared import (
    execute_http_ledger_delivery,
    sanitize_header_value,
)
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import extract_ack_id
from security import scrub_string_value
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError

logger = structlog.get_logger(__name__)


def _resolve_mdm_http_target(
    all_conns: tuple[ConnectionSpec, ...],
    *,
    source_slug: str,
    batch: DeviceCommandBatch,
) -> Result[tuple[ConnectionSpec | None, str], DomainError]:
    # Strictly MDM category only (prevents cross-system credential exfiltration)
    active_mdm_http_conns = [
        c
        for c in all_conns
        if c.status is ConnectionStatus.ACTIVE
        and c.category == ConnectionCategory.MDM.value
        and c.protocol in (ConnectionProtocol.REST, ConnectionProtocol.WEBHOOK)
    ]
    mdm_conn = next((c for c in active_mdm_http_conns if c.slug == source_slug), None)
    if mdm_conn is None and len(active_mdm_http_conns) == 1:
        mdm_conn = active_mdm_http_conns[0]

    callback_url = (batch.callback_target or "").strip()
    if not callback_url and mdm_conn is not None:
        callback_url = f"{mdm_conn.endpoint_url.rstrip('/')}/command-callbacks"
    if not callback_url:
        return Result.fail(
            NotFoundError(
                code="MDM_CALLBACK_TARGET_NOT_FOUND",
                message=(
                    f"No callback_target URL or active MDM connection found for batch "
                    f"'{batch.id}' (source_system='{batch.source_system}')."
                ),
                remediation_hint=(
                    "Provide callback_target in the command request or configure an active MDM connection."
                ),
            )
        )
    target_origin = normalized_origin(callback_url)
    if target_origin is None:
        return Result.fail(
            ValidationError(
                code="INVALID_MDM_CALLBACK_URL",
                message=f"Invalid MDM callback_target URL '{scrub_string_value(callback_url)}'.",
                remediation_hint=(
                    "Provide an http(s) callback URL without credentials matching the registered MDM connection."
                ),
            )
        )
    origin_display = f"{target_origin[0]}://{target_origin[1]}:{target_origin[2]}"
    if mdm_conn is not None:
        allowed_origins: set[tuple[str, str, int]] = set()
        conn_origin = normalized_origin(mdm_conn.endpoint_url)
        if conn_origin is not None:
            allowed_origins.add(conn_origin)
        raw_extra = mdm_conn.public_config_json.get("allowed_callback_origins")
        if isinstance(raw_extra, list):
            for raw_item in raw_extra:
                if isinstance(raw_item, str):
                    extra_origin = normalized_origin(raw_item)
                    if extra_origin is not None:
                        allowed_origins.add(extra_origin)
        if target_origin not in allowed_origins:
            return Result.fail(
                ValidationError(
                    code="MDM_CALLBACK_ORIGIN_MISMATCH",
                    message=(
                        f"Callback URL origin '{origin_display}' "
                        f"does not match registered MDM connection '{mdm_conn.slug}'."
                    ),
                    remediation_hint=(
                        "Use the MDM connection's configured endpoint origin or whitelist it in "
                        "public_config_json.allowed_callback_origins."
                    ),
                )
            )
    elif batch.callback_target:
        return Result.fail(
            ValidationError(
                code="MDM_CALLBACK_ORIGIN_MISMATCH",
                message=(
                    f"Cannot send callback to untrusted origin '{origin_display}' without a matching "
                    f"active MDM connection for source_system '{batch.source_system}'."
                ),
                remediation_hint="Register an active MDM connection matching the callback URL origin.",
            )
        )
    return Result.ok((mdm_conn, callback_url))


async def deliver_mdm_http_callback(
    *,
    http_client: HttpClientPort,
    delivery_executor: DeliveryExecutorPort,
    secret_provider: ConnectionSecretLookupPort | None,
    oauth2_token_manager: OAuth2TokenManagerPort | None,
    mtls_configured: bool,
    all_conns: tuple[ConnectionSpec, ...],
    source_slug: str,
    batch: DeviceCommandBatch,
    command_count: int,
    parts: list[tuple[JsonDict, bytes, int]],
    event_kind: str,
    idempotency_key: str,
    correlation_id: str,
) -> Result[DeliveryReceipt, DomainError]:
    """Validate SSRF origin/auth and deliver MDM callback parts over REST/Webhook."""
    target_res = _resolve_mdm_http_target(all_conns, source_slug=source_slug, batch=batch)
    if target_res.is_err:
        return Result.fail(target_res.unwrap_err())
    mdm_conn, callback_url = target_res.unwrap()

    auth_headers: dict[str, str] = {}
    if mdm_conn is not None:
        auth_res = await resolve_connection_auth(
            connection_id=mdm_conn.id,
            auth_type=mdm_conn.auth_type,
            secret_ref=mdm_conn.secret_ref,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            mtls_configured=mtls_configured,
        )
        if auth_res.is_err:
            return Result.fail(auth_res.unwrap_err())
        auth_headers = dict(auth_res.unwrap().headers)

    logger.info(
        "mdm_command_callback_delivering",
        batch_id=batch.id,
        source_system=batch.source_system,
        event_kind=event_kind,
        command_count=command_count,
        part_count=len(parts),
        callback_transport=batch.callback_transport.value,
        correlation_id=scrub_string_value(correlation_id),
    )
    last_http_receipt: DeliveryReceipt | None = None
    for idx, (part_dict, part_bytes, part_count) in enumerate(parts, start=1):
        part_idem = idempotency_key if len(parts) == 1 else f"{idempotency_key}:part:{idx}"
        headers: dict[str, str] = {
            **auth_headers,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": part_idem,
            "X-Correlation-Id": sanitize_header_value(correlation_id),
            "X-Event-Type": f"mdm.command.{event_kind.lower()}",
        }
        part_res = await execute_http_ledger_delivery(
            http_client=http_client,
            delivery_executor=delivery_executor,
            endpoint_url=callback_url,
            headers=headers,
            idempotency_key=part_idem,
            target_system=batch.source_system,
            batch_id=batch.id,
            record_count=part_count,
            payload_dict=part_dict,
            payload_bytes=part_bytes,
            correlation_id=correlation_id,
            error_code_prefix="MDM_CALLBACK",
            target_label=f"MDM {batch.source_system}",
            extract_ack=lambda body: extract_ack_id(body, fallback=f"mdm_cb:{batch.id}"),
        )
        if part_res.is_err:
            return Result.fail(part_res.unwrap_err())
        last_http_receipt = part_res.unwrap()
    if last_http_receipt is None:
        return Result.fail(
            ValidationError(
                code="EMPTY_CALLBACK_PARTS",
                message="No HTTP callback parts were generated for MDM batch delivery.",
                remediation_hint="Ensure callback chunking produces at least one part.",
            )
        )
    return Result.ok(last_http_receipt)
