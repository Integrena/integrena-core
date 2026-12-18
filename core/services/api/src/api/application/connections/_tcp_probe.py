"""SSRF-checked, DNS-pinned non-blocking TCP connectivity probe for broker and SFTP endpoints."""

from __future__ import annotations

import asyncio

import structlog

from api.application.connections._validation import (
    effective_ssrf_policy,
    validate_ssrf_hostname_and_literal,
)
from security import (
    AsyncSystemDnsResolver,
    IpAddress,
    SsrfPolicy,
    evaluate_ip_ssrf_policy,
    scrub_string_value,
)
from seedwork import DomainError, Result, TransientError, ValidationError

logger = structlog.get_logger(__name__)

_MAX_CLOSE_WAIT_SECONDS = 2.0


async def probe_tcp_endpoint(
    host: str,
    port: int,
    *,
    allow_http: bool = False,
    ssrf_policy: SsrfPolicy | None = None,
    timeout_seconds: float = 5.0,
) -> Result[str, DomainError]:
    """Perform an SSRF-checked, DNS-pinned non-blocking TCP connectivity probe for Kafka or SFTP."""
    effective_policy = effective_ssrf_policy(
        allow_http=allow_http,
        ssrf_policy=ssrf_policy,
        dns_timeout_seconds=timeout_seconds,
    )
    host_res = validate_ssrf_hostname_and_literal(host, policy=effective_policy)
    if host_res.is_err:
        return Result.fail(host_res.unwrap_err())
    clean_host, literal_ip = host_res.unwrap()
    resolved_ips: tuple[IpAddress, ...]
    if literal_ip is not None:
        resolved_ips = (literal_ip,)
    else:
        try:
            resolved_ips = await AsyncSystemDnsResolver(
                timeout_seconds=effective_policy.dns_timeout_seconds
            ).resolve_ips(clean_host)
        except (TimeoutError, OSError, ValueError) as exc:
            logger.exception(
                "tcp_probe_dns_resolution_failed",
                host=clean_host,
                port=port,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="TCP_DNS_RESOLUTION_FAILED",
                    message=f"DNS resolution failed for {clean_host}:{port}.",
                    remediation_hint="Verify internal DNS records and host connectivity.",
                )
            )
    if not resolved_ips:
        return Result.fail(
            TransientError(
                code="TCP_DNS_RESOLUTION_FAILED",
                message=f"DNS returned zero IP addresses for '{clean_host}'.",
                remediation_hint="Verify DNS A/AAAA records for the endpoint.",
            )
        )
    for resolved_ip in resolved_ips:
        violation = evaluate_ip_ssrf_policy(resolved_ip, effective_policy)
        if violation is not None:
            logger.error(
                "tcp_probe_ssrf_blocked",
                host=clean_host,
                port=port,
                reason=violation.value,
            )
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=(
                        f"TCP probe target '{clean_host}' resolved to a restricted IP "
                        f"({violation.value})."
                    ),
                    remediation_hint="Do not target cloud metadata, link-local, or disallowed IPs.",
                )
            )
    pinned_ip = str(resolved_ips[0])
    writer: asyncio.StreamWriter | None = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(pinned_ip, port),
            timeout=timeout_seconds,
        )
        _ = reader
        return Result.ok(f"TCP reachability verified for {clean_host}:{port}.")
    except (OSError, TimeoutError) as exc:
        logger.exception(
            "tcp_probe_connect_failed",
            host=clean_host,
            port=port,
            error=scrub_string_value(str(exc)),
        )
        return Result.fail(
            TransientError(
                code="TCP_ENDPOINT_UNREACHABLE",
                message=f"Could not connect to {clean_host}:{port}.",
                remediation_hint="Verify host, port, firewall rules, and broker/SFTP service status.",
            )
        )
    finally:
        if writer is not None:
            writer.close()
            try:
                await asyncio.wait_for(
                    writer.wait_closed(),
                    timeout=min(timeout_seconds, _MAX_CLOSE_WAIT_SECONDS),
                )
            except (TimeoutError, OSError):
                logger.warning("tcp_probe_close_timed_out", host=clean_host, port=port)
