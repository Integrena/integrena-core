"""Open/Closed stateless channel delivery strategies with delivery-time IP-pinned SSRF & secret_store."""

from __future__ import annotations

import asyncio
import json
import smtplib
import socket
import ssl
from collections.abc import Mapping
from datetime import UTC, datetime
from email.message import EmailMessage
from urllib.parse import urlsplit

import httpx
import structlog

from notification.domain import (
    NotificationChannel,
    NotificationDeliveryError,
    NotificationSeverity,
    NotificationTerminalDeliveryError,
)
from notification.ports import (
    ChannelDeliveryContext,
    ChannelDeliveryReceipt,
    NotificationChannelStrategyPort,
)
from secret_store import SecretProviderPort
from security import (
    AsyncHostResolverPort,
    HmacSha256Signer,
    SsrfPolicy,
    scrub_string_value,
    validate_target_url_async,
)
from security.http_ssrf import SsrfPinnedConnectionError
from seedwork import DomainError, JsonDict, Result

logger = structlog.get_logger(__name__)

_PAGERDUTY_EVENTS_V2_URL = "https://events.pagerduty.com/v2/enqueue"
_PAGERDUTY_SEVERITY_MAP: Mapping[NotificationSeverity, str] = {
    NotificationSeverity.INFO: "info",
    NotificationSeverity.WARNING: "warning",
    NotificationSeverity.HIGH: "error",
    NotificationSeverity.CRITICAL: "critical",
}


def _format_safe_destination(url: str) -> str:
    """Return strictly ``scheme://host[:port]`` with zero path/query/userinfo secret leakage."""
    parsed = urlsplit(url.strip())
    scheme = parsed.scheme.lower() or "https"
    host = parsed.hostname or "<invalid-host>"
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    try:
        port = parsed.port
    except ValueError:
        port = None
    port_suffix = f":{port}" if port is not None else ""
    return f"{scheme}://{host}{port_suffix}"


def _contains_crlf(value: str) -> bool:
    return "\r" in value or "\n" in value


def _effective_title_and_body(context: ChannelDeliveryContext) -> tuple[str, str]:
    title = context.delivery.rendered_title or context.record.title
    body = context.delivery.rendered_body or context.record.body
    return title, body


def _classify_http_status(
    *,
    channel: NotificationChannel,
    status_code: int,
    safe_destination: str,
) -> Result[ChannelDeliveryReceipt, DomainError]:
    if 200 <= status_code < 300:
        return Result.ok(ChannelDeliveryReceipt(http_status=status_code))
    if status_code == 429 or status_code >= 500:
        return Result.fail(
            NotificationDeliveryError(
                code=f"{channel.value}_HTTP_{status_code}",
                message=(
                    f"{channel.value} destination '{safe_destination}' returned retryable "
                    f"HTTP {status_code}."
                ),
                http_status=status_code,
                remediation_hint="Temporal will retry with exponential backoff; verify endpoint health.",
            )
        )
    return Result.fail(
        NotificationTerminalDeliveryError(
            code=f"{channel.value}_HTTP_{status_code}",
            message=(
                f"{channel.value} destination '{safe_destination}' rejected payload with "
                f"HTTP {status_code}."
            ),
            http_status=status_code,
            remediation_hint="Verify route credentials, webhook URL, and target payload expectations.",
        )
    )


async def _post_ssrf_guarded_json(
    *,
    channel: NotificationChannel,
    url: str,
    body_bytes: bytes,
    headers: Mapping[str, str],
    ssrf_policy: SsrfPolicy,
    http_client: httpx.AsyncClient,
    resolver: AsyncHostResolverPort | None = None,
) -> Result[ChannelDeliveryReceipt, DomainError]:
    """Validate destination IP at delivery time and stream POST without buffering response body."""
    for key, val in headers.items():
        if _contains_crlf(key) or _contains_crlf(val):
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code=f"{channel.value}_INVALID_HEADERS",
                    message=f"{channel.value} header '{key}' contains forbidden CR/LF characters.",
                    remediation_hint="Ensure event types and header metadata do not contain newlines.",
                )
            )

    safe_destination = _format_safe_destination(url)
    ssrf_res = await validate_target_url_async(url, policy=ssrf_policy, resolver=resolver)
    if ssrf_res.is_err:
        err = ssrf_res.unwrap_err()
        return Result.fail(
            NotificationTerminalDeliveryError(
                code="NOTIFICATION_SSRF_BLOCKED",
                message=(
                    f"Blocked {channel.value} delivery to '{safe_destination}': "
                    f"{scrub_string_value(err.message)}"
                ),
                remediation_hint=err.remediation_hint,
            )
        )
    try:
        async with http_client.stream(
            "POST",
            url,
            content=body_bytes,
            headers=dict(headers),
            follow_redirects=False,
            timeout=10.0,
        ) as response:
            status_code = response.status_code
    except SsrfPinnedConnectionError as exc:
        return Result.fail(
            NotificationTerminalDeliveryError(
                code="NOTIFICATION_SSRF_BLOCKED",
                message=(
                    f"Blocked {channel.value} delivery to '{safe_destination}': "
                    f"{scrub_string_value(exc.domain_error.message)}"
                ),
                remediation_hint=exc.domain_error.remediation_hint,
            )
        )
    except ssl.SSLCertVerificationError as exc:
        return Result.fail(
            NotificationTerminalDeliveryError(
                code=f"{channel.value}_TLS_CERT_ERROR",
                message=(
                    f"{channel.value} TLS certificate verification failed for '{safe_destination}': "
                    f"{scrub_string_value(str(exc))}"
                ),
                remediation_hint="Install a valid TLS certificate matching the destination hostname.",
            )
        )
    except ssl.SSLError as exc:
        return Result.fail(
            NotificationDeliveryError(
                code=f"{channel.value}_TLS_ERROR",
                message=(
                    f"{channel.value} TLS handshake failed for '{safe_destination}': "
                    f"{scrub_string_value(str(exc))}"
                ),
                remediation_hint="Verify TLS protocol compatibility and network path to destination.",
            )
        )
    except (httpx.LocalProtocolError, ValueError) as exc:
        return Result.fail(
            NotificationTerminalDeliveryError(
                code=f"{channel.value}_INVALID_REQUEST",
                message=(
                    f"{channel.value} request to '{safe_destination}' rejected locally: "
                    f"{scrub_string_value(str(exc))}"
                ),
                remediation_hint="Verify route endpoint URL and header configuration.",
            )
        )
    except httpx.TimeoutException:
        return Result.fail(
            NotificationDeliveryError(
                code=f"{channel.value}_TIMEOUT",
                message=f"{channel.value} delivery to '{safe_destination}' timed out.",
                remediation_hint="Verify downstream endpoint latency and egress firewall rules.",
            )
        )
    except httpx.HTTPError as exc:
        return Result.fail(
            NotificationDeliveryError(
                code=f"{channel.value}_TRANSPORT_ERROR",
                message=(
                    f"{channel.value} delivery to '{safe_destination}' failed: "
                    f"{scrub_string_value(str(exc))}"
                ),
                remediation_hint="Check network reachability and TLS trust chain.",
            )
        )
    return _classify_http_status(
        channel=channel,
        status_code=status_code,
        safe_destination=safe_destination,
    )


class InAppChannelStrategy:
    """In-App inbox alerts are persisted directly in Stage 2."""

    async def deliver(
        self, context: ChannelDeliveryContext
    ) -> Result[ChannelDeliveryReceipt, DomainError]:
        return Result.ok(
            ChannelDeliveryReceipt(
                http_status=None,
                external_message_id=context.record.id,
            )
        )


class LocalSinkChannelStrategy:
    """Structured local/dev delivery sink for testing notification pipelines without external SaaS."""

    async def deliver(
        self, context: ChannelDeliveryContext
    ) -> Result[ChannelDeliveryReceipt, DomainError]:
        title, _ = _effective_title_and_body(context)
        logger.info(
            "notification_local_sink_delivered",
            delivery_id=context.delivery.id,
            notification_id=context.record.id,
            event_type=context.record.event_type,
            severity=context.record.severity.value,
            title=title,
        )
        return Result.ok(
            ChannelDeliveryReceipt(
                http_status=200,
                external_message_id=f"local-sink:{context.delivery.id}",
            )
        )


class SignedWebhookChannelStrategy:
    """SSRF-guarded outbound JSON webhook signed with HMAC-SHA256 + timestamp."""

    def __init__(
        self,
        *,
        secret_provider: SecretProviderPort | None,
        ssrf_policy: SsrfPolicy,
        http_client: httpx.AsyncClient,
        signer: HmacSha256Signer | None = None,
        resolver: AsyncHostResolverPort | None = None,
        header_prefix: str = "X-Notification",
    ) -> None:
        self._secrets = secret_provider
        self._ssrf = ssrf_policy
        self._http = http_client
        self._signer = signer or HmacSha256Signer()
        self._resolver = resolver
        self._header_prefix = header_prefix.strip() or "X-Notification"

    async def deliver(
        self, context: ChannelDeliveryContext
    ) -> Result[ChannelDeliveryReceipt, DomainError]:
        route = context.route
        if route is None or not route.endpoint_url or not route.secret_ref:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="WEBHOOK_ROUTE_MISCONFIGURED",
                    message="Webhook delivery requires an active route with endpoint_url and secret_ref.",
                )
            )
        if self._secrets is None:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="SECRET_STORE_UNAVAILABLE",
                    message="Secret provider is not configured for webhook signing.",
                )
            )
        secret_res = self._secrets.get_secret(route.secret_ref)
        if secret_res.is_err:
            err = secret_res.unwrap_err()
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="WEBHOOK_SECRET_MISSING",
                    message=f"Unable to load signing secret '{route.secret_ref}': {err.message}",
                )
            )

        title, body_text = _effective_title_and_body(context)
        body: JsonDict = {
            "notification_id": context.record.id,
            "delivery_id": context.delivery.id,
            "event_type": context.record.event_type,
            "category": context.record.category.value,
            "severity": context.record.severity.value,
            "title": title,
            "body": body_text,
            "correlation_id": context.record.correlation_id,
            "deep_link_path": context.record.deep_link_path,
            "created_at": context.record.created_at.isoformat(),
        }
        body_bytes = json.dumps(body, separators=(",", ":"), sort_keys=True).encode("utf-8")
        ts = int(datetime.now(UTC).timestamp())
        sig_res = self._signer.sign(
            secret=secret_res.unwrap().encode("utf-8"),
            payload=body_bytes,
            timestamp_unix=ts,
        )
        if sig_res.is_err:
            return Result.fail(sig_res.unwrap_err())

        prefix = self._header_prefix
        headers = {
            "Content-Type": "application/json",
            f"{prefix}-Timestamp": str(ts),
            f"{prefix}-Signature-256": f"sha256={sig_res.unwrap()}",
            f"{prefix}-Event": context.record.event_type,
            f"{prefix}-Delivery-Id": context.delivery.id,
        }
        return await _post_ssrf_guarded_json(
            channel=NotificationChannel.WEBHOOK,
            url=route.endpoint_url,
            body_bytes=body_bytes,
            headers=headers,
            ssrf_policy=self._ssrf,
            http_client=self._http,
            resolver=self._resolver,
        )


class SlackWebhookChannelStrategy:
    """Slack Incoming Webhook strategy reading secret-bearing URL strictly from secret_store."""

    def __init__(
        self,
        *,
        secret_provider: SecretProviderPort | None,
        ssrf_policy: SsrfPolicy,
        http_client: httpx.AsyncClient,
        resolver: AsyncHostResolverPort | None = None,
    ) -> None:
        self._secrets = secret_provider
        self._ssrf = ssrf_policy
        self._http = http_client
        self._resolver = resolver

    async def deliver(
        self, context: ChannelDeliveryContext
    ) -> Result[ChannelDeliveryReceipt, DomainError]:
        route = context.route
        if route is None or not route.secret_ref or self._secrets is None:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="SLACK_SECRET_REF_MISSING",
                    message="Slack delivery requires a configured secret_ref and SecretProviderPort.",
                )
            )
        url_res = self._secrets.get_secret(route.secret_ref)
        if url_res.is_err:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="SLACK_WEBHOOK_SECRET_NOT_FOUND",
                    message=f"Could not resolve Slack webhook secret '{route.secret_ref}'.",
                )
            )
        title, body_text = _effective_title_and_body(context)
        payload: JsonDict = {
            "text": f"[{context.record.severity.value}] {title}",
            "blocks": [
                {
                    "type": "header",
                    "text": {
                        "type": "plain_text",
                        "text": f"[{context.record.severity.value}] {title}"[:150],
                    },
                },
                {
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": body_text[:2800]},
                },
            ],
        }
        return await _post_ssrf_guarded_json(
            channel=NotificationChannel.SLACK,
            url=url_res.unwrap().strip(),
            body_bytes=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            ssrf_policy=self._ssrf,
            http_client=self._http,
            resolver=self._resolver,
        )


class TeamsWebhookChannelStrategy:
    """Microsoft Teams Webhook strategy reading secret-bearing URL strictly from secret_store."""

    def __init__(
        self,
        *,
        secret_provider: SecretProviderPort | None,
        ssrf_policy: SsrfPolicy,
        http_client: httpx.AsyncClient,
        resolver: AsyncHostResolverPort | None = None,
    ) -> None:
        self._secrets = secret_provider
        self._ssrf = ssrf_policy
        self._http = http_client
        self._resolver = resolver

    async def deliver(
        self, context: ChannelDeliveryContext
    ) -> Result[ChannelDeliveryReceipt, DomainError]:
        route = context.route
        if route is None or not route.secret_ref or self._secrets is None:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="TEAMS_SECRET_REF_MISSING",
                    message="Teams delivery requires a configured secret_ref and SecretProviderPort.",
                )
            )
        url_res = self._secrets.get_secret(route.secret_ref)
        if url_res.is_err:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="TEAMS_WEBHOOK_SECRET_NOT_FOUND",
                    message=f"Could not resolve Teams webhook secret '{route.secret_ref}'.",
                )
            )
        title, body_text = _effective_title_and_body(context)
        payload: JsonDict = {
            "type": "message",
            "attachments": [
                {
                    "contentType": "application/vnd.microsoft.card.adaptive",
                    "content": {
                        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                        "type": "AdaptiveCard",
                        "version": "1.4",
                        "body": [
                            {
                                "type": "TextBlock",
                                "weight": "Bolder",
                                "size": "Medium",
                                "text": f"[{context.record.severity.value}] {title}",
                            },
                            {
                                "type": "TextBlock",
                                "wrap": True,
                                "text": body_text,
                            },
                        ],
                    },
                }
            ],
        }
        return await _post_ssrf_guarded_json(
            channel=NotificationChannel.TEAMS,
            url=url_res.unwrap().strip(),
            body_bytes=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            ssrf_policy=self._ssrf,
            http_client=self._http,
            resolver=self._resolver,
        )


class PagerDutyEventsV2Strategy:
    """PagerDuty Events API v2 strategy with dedup_key coalescing and secret_store routing key."""

    def __init__(
        self,
        *,
        secret_provider: SecretProviderPort | None,
        ssrf_policy: SsrfPolicy,
        http_client: httpx.AsyncClient,
        events_url: str = _PAGERDUTY_EVENTS_V2_URL,
        resolver: AsyncHostResolverPort | None = None,
    ) -> None:
        self._secrets = secret_provider
        self._ssrf = ssrf_policy
        self._http = http_client
        self._events_url = events_url
        self._resolver = resolver

    async def deliver(
        self, context: ChannelDeliveryContext
    ) -> Result[ChannelDeliveryReceipt, DomainError]:
        route = context.route
        if route is None or not route.secret_ref or self._secrets is None:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="PAGERDUTY_ROUTING_KEY_REF_MISSING",
                    message="PagerDuty delivery requires a configured secret_ref and SecretProviderPort.",
                )
            )
        key_res = self._secrets.get_secret(route.secret_ref)
        if key_res.is_err:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="PAGERDUTY_ROUTING_KEY_NOT_FOUND",
                    message=f"Could not resolve PagerDuty routing key '{route.secret_ref}'.",
                )
            )
        title, body_text = _effective_title_and_body(context)
        payload: JsonDict = {
            "routing_key": key_res.unwrap().strip(),
            "event_action": "trigger",
            "dedup_key": context.record.dedup_key[:255],
            "payload": {
                "summary": f"{title}: {body_text}"[:1024],
                "source": context.record.source_service,
                "severity": _PAGERDUTY_SEVERITY_MAP[context.record.severity],
                "timestamp": context.record.created_at.isoformat(),
                "custom_details": {
                    "notification_id": context.record.id,
                    "event_type": context.record.event_type,
                    "correlation_id": context.record.correlation_id or "",
                },
            },
        }
        return await _post_ssrf_guarded_json(
            channel=NotificationChannel.PAGERDUTY,
            url=self._events_url,
            body_bytes=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            ssrf_policy=self._ssrf,
            http_client=self._http,
            resolver=self._resolver,
        )


class _PinnedSmtpClient(smtplib.SMTP):
    """SMTP client pinning TCP socket connects to an SSRF-validated IP while preserving TLS SNI."""

    def __init__(
        self,
        *,
        pinned_ip: str,
        sni_host: str,
        port: int,
        timeout: float = 10.0,
    ) -> None:
        self._pinned_ip = pinned_ip
        self._sni_host = sni_host
        super().__init__(host=sni_host, port=port, timeout=timeout)

    def _get_socket(
        self, host: str, port: int, timeout: float | None
    ) -> socket.socket:  # pragma: no cover - thin socket override
        _ = host
        self._host = self._sni_host
        return socket.create_connection((self._pinned_ip, port), timeout, self.source_address)


class _PinnedSmtpSslClient(smtplib.SMTP_SSL):
    """Implicit-TLS SMTP client (port 465) pinning TCP connects to SSRF-validated IP with SNI."""

    def __init__(
        self,
        *,
        pinned_ip: str,
        sni_host: str,
        port: int,
        context: ssl.SSLContext,
        timeout: float = 10.0,
    ) -> None:
        self._pinned_ip = pinned_ip
        self._sni_host = sni_host
        super().__init__(host=sni_host, port=port, timeout=timeout, context=context)

    def _get_socket(
        self, host: str, port: int, timeout: float | None
    ) -> ssl.SSLSocket:  # pragma: no cover - thin socket override
        _ = host
        self._host = self._sni_host
        raw_sock = socket.create_connection((self._pinned_ip, port), timeout, self.source_address)
        return self.context.wrap_socket(raw_sock, server_hostname=self._sni_host)


def _parse_bool_config(raw: object, *, default: bool) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        lowered = raw.strip().lower()
        if lowered in {"true", "1", "yes"}:
            return True
        if lowered in {"false", "0", "no"}:
            return False
    return default


def _send_smtp_sync(
    *,
    pinned_ips: tuple[str, ...],
    smtp_host: str,
    smtp_port: int,
    use_tls: bool,
    implicit_tls: bool,
    username: str | None,
    password: str | None,
    from_address: str,
    to_addresses: list[str],
    subject: str,
    body: str,
) -> None:
    msg = EmailMessage()
    msg["From"] = from_address
    msg["To"] = ", ".join(to_addresses)
    msg["Subject"] = subject
    msg.set_content(body)
    tls_context = ssl.create_default_context()
    last_connect_exc: OSError | None = None
    for pinned_ip in pinned_ips:
        try:
            if implicit_tls or smtp_port == 465:
                client: smtplib.SMTP = _PinnedSmtpSslClient(
                    pinned_ip=pinned_ip,
                    sni_host=smtp_host,
                    port=smtp_port,
                    context=tls_context,
                    timeout=10.0,
                )
            else:
                client = _PinnedSmtpClient(
                    pinned_ip=pinned_ip,
                    sni_host=smtp_host,
                    port=smtp_port,
                    timeout=10.0,
                )
        except ssl.SSLError:
            raise
        except OSError as exc:
            last_connect_exc = exc
            continue
        with client as smtp:
            if not (implicit_tls or smtp_port == 465) and use_tls:
                smtp.starttls(context=tls_context)
            if username and password:
                smtp.login(username, password)
            smtp.send_message(msg)
        return
    if last_connect_exc is not None:
        raise last_connect_exc
    raise OSError(f"Unable to connect to any SSRF-validated IP for SMTP host '{smtp_host}'")


class SmtpEmailChannelStrategy:
    """Off-loop IP-pinned SSRF-guarded SMTP email delivery using secret_store credentials and TLS."""

    def __init__(
        self,
        *,
        secret_provider: SecretProviderPort | None,
        ssrf_policy: SsrfPolicy | None = None,
        resolver: AsyncHostResolverPort | None = None,
        default_from_address: str = "alerts@localhost",
    ) -> None:
        self._secrets = secret_provider
        self._ssrf = ssrf_policy or SsrfPolicy()
        self._resolver = resolver
        self._default_from_address = default_from_address.strip() or "alerts@localhost"

    async def deliver(
        self, context: ChannelDeliveryContext
    ) -> Result[ChannelDeliveryReceipt, DomainError]:
        route = context.route
        if route is None:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="EMAIL_ROUTE_MISSING",
                    message="SMTP email delivery requires an active notification route.",
                )
            )
        cfg = route.channel_config
        smtp_host = cfg.get("smtp_host")
        raw_port = cfg.get("smtp_port", 587)
        raw_use_tls = cfg.get("use_tls", True)
        from_addr = cfg.get("from_address", self._default_from_address)
        raw_recipients = cfg.get("to_addresses")
        username = cfg.get("smtp_username")

        if not isinstance(smtp_host, str) or not smtp_host.strip():
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="EMAIL_SMTP_HOST_MISSING",
                    message="EMAIL route is missing channel_config.smtp_host.",
                )
            )
        if (
            not isinstance(raw_port, int)
            or isinstance(raw_port, bool)
            or not (1 <= raw_port <= 65535)
        ):
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="EMAIL_INVALID_SMTP_PORT",
                    message="EMAIL route channel_config.smtp_port must be between 1 and 65535.",
                )
            )
        if not isinstance(raw_recipients, list):
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="EMAIL_RECIPIENTS_MISSING",
                    message="EMAIL route is missing channel_config.to_addresses.",
                )
            )
        recipients = [
            addr.strip() for addr in raw_recipients if isinstance(addr, str) and addr.strip()
        ]
        if not recipients:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="EMAIL_RECIPIENTS_EMPTY",
                    message="EMAIL route must specify at least one recipient email address.",
                )
            )

        cleaned_host = smtp_host.strip()
        cleaned_from = (
            from_addr.strip()
            if isinstance(from_addr, str) and from_addr.strip()
            else self._default_from_address
        )
        title, body_text = _effective_title_and_body(context)
        if (
            _contains_crlf(cleaned_host)
            or _contains_crlf(cleaned_from)
            or _contains_crlf(title)
            or any(_contains_crlf(addr) for addr in recipients)
        ):
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="EMAIL_INVALID_HEADER",
                    message="SMTP header field contains forbidden CR/LF characters.",
                    remediation_hint="Ensure from_address, to_addresses, and subject contain single-line values.",
                )
            )

        bracketed_host = (
            f"[{cleaned_host}]"
            if ":" in cleaned_host and not cleaned_host.startswith("[")
            else cleaned_host
        )
        probe_scheme = "http" if self._ssrf.allow_http else "https"
        ssrf_res = await validate_target_url_async(
            f"{probe_scheme}://{bracketed_host}:{raw_port}",
            policy=self._ssrf,
            resolver=self._resolver,
        )
        if ssrf_res.is_err:
            err = ssrf_res.unwrap_err()
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="NOTIFICATION_SSRF_BLOCKED",
                    message=(
                        f"Blocked EMAIL delivery to '{cleaned_host}:{raw_port}': "
                        f"{scrub_string_value(err.message)}"
                    ),
                    remediation_hint=err.remediation_hint,
                )
            )
        pinned_ips = tuple(str(ip) for ip in ssrf_res.unwrap().resolved_ips)

        use_tls = _parse_bool_config(raw_use_tls, default=True)
        implicit_tls = _parse_bool_config(cfg.get("implicit_tls"), default=(raw_port == 465))
        password: str | None = None
        if route.secret_ref:
            if self._secrets is None:
                return Result.fail(
                    NotificationTerminalDeliveryError(
                        code="SECRET_STORE_UNAVAILABLE",
                        message="Secret provider is required to resolve SMTP password secret_ref.",
                    )
                )
            pw_res = self._secrets.get_secret(route.secret_ref)
            if pw_res.is_err:
                return Result.fail(
                    NotificationTerminalDeliveryError(
                        code="SMTP_PASSWORD_SECRET_MISSING",
                        message=f"Could not resolve SMTP secret '{route.secret_ref}'.",
                    )
                )
            password = pw_res.unwrap()

        try:
            await asyncio.to_thread(
                _send_smtp_sync,
                pinned_ips=pinned_ips,
                smtp_host=cleaned_host,
                smtp_port=raw_port,
                use_tls=use_tls,
                implicit_tls=implicit_tls,
                username=username.strip()
                if isinstance(username, str) and username.strip()
                else None,
                password=password,
                from_address=cleaned_from,
                to_addresses=recipients,
                subject=title,
                body=body_text,
            )
        except ValueError as exc:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="EMAIL_INVALID_HEADER",
                    message=f"Invalid SMTP message headers: {scrub_string_value(str(exc))}",
                )
            )
        except ssl.SSLCertVerificationError as exc:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="SMTP_TLS_CERT_ERROR",
                    message=f"SMTP TLS certificate verification failed: {scrub_string_value(str(exc))}",
                    remediation_hint="Install a valid TLS certificate matching the SMTP hostname.",
                )
            )
        except smtplib.SMTPAuthenticationError as exc:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="SMTP_AUTH_FAILED",
                    message=f"SMTP authentication rejected: {scrub_string_value(str(exc))}",
                    http_status=exc.smtp_code,
                )
            )
        except smtplib.SMTPRecipientsRefused as exc:
            return Result.fail(
                NotificationTerminalDeliveryError(
                    code="SMTP_RECIPIENTS_REFUSED",
                    message=f"SMTP server refused recipient(s): {scrub_string_value(str(exc))}",
                    remediation_hint="Verify recipient email addresses in channel_config.to_addresses.",
                )
            )
        except smtplib.SMTPResponseException as exc:
            if 500 <= exc.smtp_code < 600:
                return Result.fail(
                    NotificationTerminalDeliveryError(
                        code=f"SMTP_PERMANENT_{exc.smtp_code}",
                        message=f"SMTP permanent rejection ({exc.smtp_code}): {scrub_string_value(str(exc))}",
                        http_status=exc.smtp_code,
                        remediation_hint="Inspect SMTP sender/recipient policy and route configuration.",
                    )
                )
            return Result.fail(
                NotificationDeliveryError(
                    code=f"SMTP_TRANSIENT_{exc.smtp_code}",
                    message=f"SMTP temporary failure ({exc.smtp_code}): {scrub_string_value(str(exc))}",
                    http_status=exc.smtp_code,
                )
            )
        except (smtplib.SMTPException, OSError, TimeoutError) as exc:
            return Result.fail(
                NotificationDeliveryError(
                    code="SMTP_TRANSPORT_ERROR",
                    message=f"SMTP delivery failed: {scrub_string_value(str(exc))}",
                )
            )

        return Result.ok(
            ChannelDeliveryReceipt(
                http_status=250,
                external_message_id=f"smtp:{context.delivery.id}",
            )
        )


def build_default_channel_strategies(
    *,
    secret_provider: SecretProviderPort | None,
    ssrf_policy: SsrfPolicy,
    http_client: httpx.AsyncClient,
    resolver: AsyncHostResolverPort | None = None,
    webhook_header_prefix: str = "X-Notification",
    default_email_from: str = "alerts@localhost",
) -> dict[NotificationChannel, NotificationChannelStrategyPort]:
    """Assemble the Open/Closed default strategy mapping for all supported channels."""
    return {
        NotificationChannel.IN_APP: InAppChannelStrategy(),
        NotificationChannel.LOCAL_SINK: LocalSinkChannelStrategy(),
        NotificationChannel.EMAIL: SmtpEmailChannelStrategy(
            secret_provider=secret_provider,
            ssrf_policy=ssrf_policy,
            resolver=resolver,
            default_from_address=default_email_from,
        ),
        NotificationChannel.WEBHOOK: SignedWebhookChannelStrategy(
            secret_provider=secret_provider,
            ssrf_policy=ssrf_policy,
            http_client=http_client,
            resolver=resolver,
            header_prefix=webhook_header_prefix,
        ),
        NotificationChannel.SLACK: SlackWebhookChannelStrategy(
            secret_provider=secret_provider,
            ssrf_policy=ssrf_policy,
            http_client=http_client,
            resolver=resolver,
        ),
        NotificationChannel.TEAMS: TeamsWebhookChannelStrategy(
            secret_provider=secret_provider,
            ssrf_policy=ssrf_policy,
            http_client=http_client,
            resolver=resolver,
        ),
        NotificationChannel.PAGERDUTY: PagerDutyEventsV2Strategy(
            secret_provider=secret_provider,
            ssrf_policy=ssrf_policy,
            http_client=http_client,
            resolver=resolver,
        ),
    }
