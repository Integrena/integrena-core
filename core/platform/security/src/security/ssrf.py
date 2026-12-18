"""SSRF protection, private/metadata IP policy evaluation, async DNS, and safe URL validation."""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import math
import re
import socket
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, TypeIs
from urllib.parse import urlparse, urlunparse

from seedwork import DomainError, Result, ValidationError

IpAddress = ipaddress.IPv4Address | ipaddress.IPv6Address
IpNetwork = ipaddress.IPv4Network | ipaddress.IPv6Network

# Cloud IMDS & link-local metadata endpoints — ALWAYS blocked even with allow_private_ips=True.
_ALWAYS_BLOCKED_METADATA_V4: tuple[ipaddress.IPv4Network, ...] = (
    ipaddress.IPv4Network("169.254.0.0/16"),  # AWS / Azure / GCP / OpenStack IMDS + link-local
    ipaddress.IPv4Network("100.100.100.200/32"),  # Alibaba Cloud IMDS
    ipaddress.IPv4Network("192.0.0.192/32"),  # Oracle Cloud metadata
)
_ALWAYS_BLOCKED_METADATA_V6: tuple[ipaddress.IPv6Network, ...] = (
    ipaddress.IPv6Network("fd00:ec2::254/128"),  # AWS IPv6 IMDS
    ipaddress.IPv6Network("fe80::/10"),  # IPv6 link-local
)

# Unconditionally blocked non-routable / tunnel / transition ranges (never allowed by allow_private_ips).
_ALWAYS_BLOCKED_UNSPECIFIED_V4: tuple[ipaddress.IPv4Network, ...] = (
    ipaddress.IPv4Network("0.0.0.0/8"),  # RFC 1122 "this host on this network" (e.g. 0.0.0.1)
)
_ALWAYS_BLOCKED_RESERVED_V4: tuple[ipaddress.IPv4Network, ...] = (
    ipaddress.IPv4Network("100.64.0.0/10"),  # RFC 6598 CGNAT
    ipaddress.IPv4Network("192.0.0.0/24"),  # IETF Protocol Assignments
    ipaddress.IPv4Network("192.0.2.0/24"),  # TEST-NET-1
    ipaddress.IPv4Network("198.18.0.0/15"),  # Benchmarking
    ipaddress.IPv4Network("198.51.100.0/24"),  # TEST-NET-2
    ipaddress.IPv4Network("203.0.113.0/24"),  # TEST-NET-3
    ipaddress.IPv4Network("224.0.0.0/4"),  # Multicast
    ipaddress.IPv4Network("240.0.0.0/4"),  # Reserved / broadcast
)
_ALWAYS_BLOCKED_TUNNEL_OR_RESERVED_V6: tuple[ipaddress.IPv6Network, ...] = (
    ipaddress.IPv6Network(
        "::/96"
    ),  # Unspecified + deprecated IPv4-compatible IPv6 (::1 checked earlier)
    ipaddress.IPv6Network("::ffff:0:0:0/96"),  # RFC 2765 SIIT IPv4-translated IPv6
    ipaddress.IPv6Network("fec0::/10"),  # Deprecated RFC 3879 site-local
    ipaddress.IPv6Network("2002::/16"),  # 6to4 IPv4-in-IPv6 tunneling
    ipaddress.IPv6Network("2001::/32"),  # Teredo tunneling
    ipaddress.IPv6Network("64:ff9b::/96"),  # NAT64 well-known prefix
    ipaddress.IPv6Network("64:ff9b:1::/48"),  # NAT64 local-use prefix
    ipaddress.IPv6Network("100::/64"),  # Discard-only
    ipaddress.IPv6Network("ff00::/8"),  # Multicast
)

# Permitted private networks ONLY when SsrfPolicy.allow_private_ips=True.
_PRIVATE_RFC1918_V4: tuple[ipaddress.IPv4Network, ...] = (
    ipaddress.IPv4Network("10.0.0.0/8"),
    ipaddress.IPv4Network("172.16.0.0/12"),
    ipaddress.IPv4Network("192.168.0.0/16"),
)
_PRIVATE_ULA_V6: tuple[ipaddress.IPv6Network, ...] = (ipaddress.IPv6Network("fc00::/7"),)

_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
_AMBIGUOUS_NUMERIC_HOST_LABEL_RE = re.compile(r"\A(?:0[xX][0-9a-fA-F]+|[0-9]+)\Z")


class SsrfViolationReason(StrEnum):
    """Typed IP-level SSRF policy violation reasons."""

    METADATA_IP_BLOCKED = "METADATA_IP_BLOCKED"
    LOOPBACK_IP_BLOCKED = "LOOPBACK_IP_BLOCKED"
    PRIVATE_IP_BLOCKED = "PRIVATE_IP_BLOCKED"
    RESERVED_IP_BLOCKED = "RESERVED_IP_BLOCKED"


@dataclass(frozen=True)
class ValidatedTarget:
    """Validated outbound URL target including all DNS-resolved IPs for IP-pinned connections."""

    hostname: str
    resolved_ips: tuple[IpAddress, ...]

    @property
    def primary_ip(self) -> IpAddress:
        return self.resolved_ips[0]


class HostResolverPort(Protocol):
    """Synchronous injectable hostname-to-IP resolver protocol."""

    def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]: ...


class AsyncHostResolverPort(Protocol):
    """Asynchronous injectable hostname-to-IP resolver protocol (non-blocking event loop)."""

    async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]: ...


class SystemDnsResolver:
    """Default synchronous DNS resolver using stdlib ``socket.getaddrinfo``."""

    def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        addr_info = socket.getaddrinfo(hostname, None, type=socket.SOCK_STREAM)
        return _extract_unique_ips(addr_info)


class AsyncSystemDnsResolver:
    """Non-blocking asyncio DNS resolver with bounded lookup timeout."""

    def __init__(self, *, timeout_seconds: float = 5.0) -> None:
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0.0:
            raise ValueError("timeout_seconds must be finite and positive")
        self._timeout_seconds = timeout_seconds

    async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        loop = asyncio.get_running_loop()
        addr_info = await asyncio.wait_for(
            loop.getaddrinfo(hostname, None, type=socket.SOCK_STREAM),
            timeout=self._timeout_seconds,
        )
        return _extract_unique_ips(addr_info)


def _extract_unique_ips(
    addr_info: Sequence[tuple[object, object, object, object, tuple[object, ...]]],
) -> tuple[IpAddress, ...]:
    resolved: list[IpAddress] = []
    seen: set[str] = set()
    for entry in addr_info:
        raw_ip = str(entry[4][0])
        if "%" in raw_ip:
            raw_ip = raw_ip.split("%", 1)[0]
        if raw_ip in seen:
            continue
        seen.add(raw_ip)
        resolved.append(ipaddress.ip_address(raw_ip))
    return tuple(resolved)


@dataclass(frozen=True)
class SsrfPolicy:
    """Immutable outbound HTTP egress SSRF policy for external endpoints.

    On-prem and private-VPC deployments commonly reach internal ERP/system endpoints over RFC-1918 or ULA
    private networks (``allow_private_ips=True``), while ALWAYS blocking cloud IMDS
    endpoints (``169.254.0.0/16``, ``100.100.100.200/32``, ``192.0.0.192/32``,
    ``fd00:ec2::254/128``, ``fe80::/10``), ``0.0.0.0/8``, IPv6 transition/compatible
    tunnels (``::/96``, ``::ffff:0:0/96``, ``fec0::/10``, 6to4, Teredo, NAT64), and
    loopback unless explicitly opted in.
    """

    allow_private_ips: bool = False
    allow_loopback: bool = False
    allow_http: bool = False
    allowed_hosts: frozenset[str] = frozenset()
    allowed_cidrs: tuple[IpNetwork, ...] = ()
    dns_timeout_seconds: float = 5.0

    def __post_init__(self) -> None:
        if not math.isfinite(self.dns_timeout_seconds) or self.dns_timeout_seconds <= 0.0:
            raise ValueError("dns_timeout_seconds must be finite and positive")

    @classmethod
    def from_cell_config(
        cls,
        *,
        allow_http: bool,
        allow_loopback: bool,
        allow_private_ips: bool,
        allowed_hosts: Sequence[str] = (),
        allowed_cidrs: Sequence[str] = (),
    ) -> SsrfPolicy:
        """Build a validated SsrfPolicy from typed RuntimeSettings egress fields."""
        parsed_cidrs = tuple(
            ipaddress.ip_network(raw.strip(), strict=False) for raw in allowed_cidrs if raw.strip()
        )
        parsed_hosts = frozenset(h.strip() for h in allowed_hosts if h.strip())
        return cls(
            allow_private_ips=allow_private_ips,
            allow_loopback=allow_loopback,
            allow_http=allow_http,
            allowed_hosts=parsed_hosts,
            allowed_cidrs=parsed_cidrs,
        )


def _ip_in_cidrs(ip: IpAddress, cidrs: tuple[IpNetwork, ...]) -> bool:
    return any(ip.version == net.version and ip in net for net in cidrs)


def is_ambiguous_numeric_hostname(hostname: str) -> bool:
    """Detect octal/hex/integer/shorthand IPv4 literals rejected by ``ipaddress.ip_address``."""
    labels = hostname.split(".")
    if not labels or len(labels) > 4:
        return False
    return all(bool(_AMBIGUOUS_NUMERIC_HOST_LABEL_RE.match(label)) for label in labels)


def evaluate_ip_ssrf_policy(ip: IpAddress, policy: SsrfPolicy) -> SsrfViolationReason | None:
    """Evaluate a resolved IP address against an ``SsrfPolicy``. Returns ``None`` if permitted."""
    candidate: IpAddress = ip
    if isinstance(candidate, ipaddress.IPv6Address) and candidate.ipv4_mapped is not None:
        candidate = candidate.ipv4_mapped

    if isinstance(candidate, ipaddress.IPv4Address):
        if candidate.is_link_local or any(candidate in net for net in _ALWAYS_BLOCKED_METADATA_V4):
            return SsrfViolationReason.METADATA_IP_BLOCKED
        if candidate.is_loopback:
            return None if policy.allow_loopback else SsrfViolationReason.LOOPBACK_IP_BLOCKED
        if candidate.is_unspecified or any(
            candidate in net for net in _ALWAYS_BLOCKED_UNSPECIFIED_V4
        ):
            return SsrfViolationReason.RESERVED_IP_BLOCKED
        if candidate.is_multicast:
            return SsrfViolationReason.RESERVED_IP_BLOCKED
        if _ip_in_cidrs(candidate, policy.allowed_cidrs):
            return None
        if any(candidate in net for net in _PRIVATE_RFC1918_V4):
            return None if policy.allow_private_ips else SsrfViolationReason.PRIVATE_IP_BLOCKED
        if any(candidate in net for net in _ALWAYS_BLOCKED_RESERVED_V4):
            return SsrfViolationReason.RESERVED_IP_BLOCKED
        if not candidate.is_global:
            return SsrfViolationReason.RESERVED_IP_BLOCKED
        return None

    # IPv6 evaluation
    if candidate.is_link_local or any(candidate in net for net in _ALWAYS_BLOCKED_METADATA_V6):
        return SsrfViolationReason.METADATA_IP_BLOCKED
    if candidate.is_loopback:
        return None if policy.allow_loopback else SsrfViolationReason.LOOPBACK_IP_BLOCKED
    if (
        candidate.is_unspecified
        or candidate.is_multicast
        or any(candidate in net for net in _ALWAYS_BLOCKED_TUNNEL_OR_RESERVED_V6)
    ):
        return SsrfViolationReason.RESERVED_IP_BLOCKED
    if _ip_in_cidrs(candidate, policy.allowed_cidrs):
        return None
    if any(candidate in net for net in _PRIVATE_ULA_V6):
        return None if policy.allow_private_ips else SsrfViolationReason.PRIVATE_IP_BLOCKED
    if not candidate.is_global:
        return SsrfViolationReason.RESERVED_IP_BLOCKED
    return None


def normalize_hostname_ascii(raw_hostname: str) -> Result[str, DomainError]:
    cleaned = raw_hostname.strip()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1].strip()
    cleaned = cleaned.lower().rstrip(".")
    if not cleaned:
        return Result.fail(
            ValidationError(
                code="SSRF_BLOCKED",
                message="Target URL is missing a hostname.",
                remediation_hint="Provide a fully qualified URL including hostname.",
            )
        )
    if "%" in cleaned or "\\" in cleaned:
        return Result.fail(
            ValidationError(
                code="SSRF_BLOCKED",
                message=f"Hostname '{cleaned}' contains forbidden zone-ID or backslash characters.",
                remediation_hint="Remove IPv6 zone identifiers (%) and backslashes from outbound URLs.",
            )
        )
    if not cleaned.isascii():
        try:
            cleaned = cleaned.encode("idna").decode("ascii").lower().rstrip(".")
        except UnicodeError:
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=f"Hostname '{cleaned}' failed IDNA ASCII normalization.",
                    remediation_hint="Provide a valid ASCII or IDNA-encodable DNS hostname.",
                )
            )
    with contextlib.suppress(ValueError):
        cleaned = str(ipaddress.ip_address(cleaned))
    return Result.ok(cleaned)


def _validate_url_syntax_and_extract_host(
    url: str,
    policy: SsrfPolicy,
) -> Result[tuple[str, IpAddress | None], DomainError]:
    stripped = url.strip()
    if not stripped or _CONTROL_CHAR_RE.search(stripped):
        return Result.fail(
            ValidationError(
                code="SSRF_BLOCKED",
                message="Target URL is empty or contains forbidden control characters.",
                remediation_hint="Provide a clean ASCII URL without control characters.",
            )
        )
    try:
        parsed = urlparse(stripped)
        _ = parsed.port
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="SSRF_BLOCKED",
                message=f"Target URL is malformed: {exc}",
                remediation_hint="Provide a valid RFC 3986 URL with a valid host and port.",
            )
        )

    allowed_schemes = ("https", "http") if policy.allow_http else ("https",)
    if parsed.scheme.lower() not in allowed_schemes:
        return Result.fail(
            ValidationError(
                code="SSRF_BLOCKED",
                message=(
                    f"URL scheme '{parsed.scheme}' is not permitted "
                    f"(allowed: {', '.join(allowed_schemes)})."
                ),
                remediation_hint="Use HTTPS for outbound external endpoints.",
            )
        )
    if parsed.username is not None or parsed.password is not None:
        return Result.fail(
            ValidationError(
                code="SSRF_BLOCKED",
                message="Embedded URL credentials (user:pass@host) are forbidden.",
                remediation_hint="Pass credentials via OAuth2, mTLS, or WS-Security instead of URL userinfo.",
            )
        )

    host_res = normalize_hostname_ascii(parsed.hostname or "")
    if host_res.is_err:
        return Result.fail(host_res.unwrap_err())
    hostname = host_res.unwrap()

    if policy.allowed_hosts:
        normalized_allowlist: set[str] = set()
        for entry in policy.allowed_hosts:
            norm_res = normalize_hostname_ascii(entry)
            if norm_res.is_ok:
                normalized_allowlist.add(norm_res.unwrap())
        if hostname not in normalized_allowlist:
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=f"Hostname '{hostname}' is not in the configured outbound allowlist.",
                    remediation_hint="Register the external endpoint hostname in the egress allowlist.",
                )
            )

    try:
        literal_ip = ipaddress.ip_address(hostname)
        return Result.ok((hostname, literal_ip))
    except ValueError:
        if is_ambiguous_numeric_hostname(hostname):
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=(
                        f"Ambiguous non-standard numeric IP literal '{hostname}' is forbidden."
                    ),
                    remediation_hint="Use canonical dotted-quad IPv4, RFC 5952 IPv6, or a DNS hostname.",
                )
            )
        return Result.ok((hostname, None))


def _evaluate_resolved_ips(
    hostname: str,
    ips: tuple[IpAddress, ...],
    policy: SsrfPolicy,
) -> Result[ValidatedTarget, DomainError]:
    if not ips:
        return Result.fail(
            ValidationError(
                code="SSRF_UNRESOLVABLE_HOST",
                message=f"DNS returned zero IP addresses for '{hostname}'.",
                remediation_hint="Verify DNS A/AAAA records for the endpoint.",
            )
        )
    for ip in ips:
        violation = evaluate_ip_ssrf_policy(ip, policy)
        if violation is not None:
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=(
                        f"Target '{hostname}' resolved to restricted IP {ip} ({violation.value})."
                    ),
                    remediation_hint="Verify endpoint URL and SsrfPolicy private-network settings.",
                )
            )
    return Result.ok(ValidatedTarget(hostname=hostname, resolved_ips=ips))


def validate_target_url(
    url: str,
    *,
    policy: SsrfPolicy | None = None,
    resolver: HostResolverPort | None = None,
) -> Result[ValidatedTarget, DomainError]:
    """Synchronously validate target URL scheme, host allowlist, and all resolved IPs."""
    effective_policy = policy or SsrfPolicy()
    effective_resolver: HostResolverPort = resolver or SystemDnsResolver()

    syntax_res = _validate_url_syntax_and_extract_host(url, effective_policy)
    if syntax_res.is_err:
        return Result.fail(syntax_res.unwrap_err())
    hostname, literal_ip = syntax_res.unwrap()

    if literal_ip is not None:
        ips: tuple[IpAddress, ...] = (literal_ip,)
    else:
        try:
            ips = effective_resolver.resolve_ips(hostname)
        except (OSError, ValueError) as exc:
            return Result.fail(
                ValidationError(
                    code="SSRF_UNRESOLVABLE_HOST",
                    message=f"DNS resolution failed for '{hostname}': {exc}",
                    remediation_hint="Verify private DNS / PrivateLink resolution inside the deployment VPC.",
                )
            )
    return _evaluate_resolved_ips(hostname, ips, effective_policy)


def _is_async_resolver(
    resolver: AsyncHostResolverPort | HostResolverPort,
) -> TypeIs[AsyncHostResolverPort]:
    return asyncio.iscoroutinefunction(resolver.resolve_ips)


async def validate_target_url_async(
    url: str,
    *,
    policy: SsrfPolicy | None = None,
    resolver: AsyncHostResolverPort | HostResolverPort | None = None,
) -> Result[ValidatedTarget, DomainError]:
    """Asynchronously validate target URL without blocking the asyncio event loop."""
    effective_policy = policy or SsrfPolicy()
    syntax_res = _validate_url_syntax_and_extract_host(url, effective_policy)
    if syntax_res.is_err:
        return Result.fail(syntax_res.unwrap_err())
    hostname, literal_ip = syntax_res.unwrap()

    if literal_ip is not None:
        ips: tuple[IpAddress, ...] = (literal_ip,)
    else:
        try:
            if resolver is None:
                async_resolver = AsyncSystemDnsResolver(
                    timeout_seconds=effective_policy.dns_timeout_seconds
                )
                ips = await async_resolver.resolve_ips(hostname)
            elif _is_async_resolver(resolver):
                ips = await asyncio.wait_for(
                    resolver.resolve_ips(hostname),
                    timeout=effective_policy.dns_timeout_seconds,
                )
            else:
                ips = await asyncio.wait_for(
                    asyncio.to_thread(resolver.resolve_ips, hostname),
                    timeout=effective_policy.dns_timeout_seconds,
                )
        except (TimeoutError, OSError, ValueError) as exc:
            return Result.fail(
                ValidationError(
                    code="SSRF_UNRESOLVABLE_HOST",
                    message=f"DNS resolution failed for '{hostname}': {exc}",
                    remediation_hint="Verify private DNS / PrivateLink resolution inside the deployment VPC.",
                )
            )
    return _evaluate_resolved_ips(hostname, ips, effective_policy)


def sanitize_url_for_logging(url: str) -> str:
    """Strip credentials, query string, fragment, and control chars before logging an endpoint URL.

    Also handles schemeless Kafka bootstrap server lists (``host:port,host2:port``) and
    schemeless SFTP addresses (``host:22/path``) without returning ``<invalid-url>``.
    """
    cleaned = _CONTROL_CHAR_RE.sub("", url.strip())
    if not cleaned:
        return "<invalid-url>"
    if "://" not in cleaned:
        # Handle comma-separated Kafka bootstrap servers (host:port) or schemeless SFTP (host:port[/path])
        parts = [p.strip() for p in cleaned.split(",") if p.strip()]
        if not parts:
            return "<invalid-url>"
        sanitized_parts: list[str] = []
        for part in parts:
            if ":" not in part:
                return "<invalid-url>"
            try:
                parsed_part = urlparse(f"tcp://{part}")
                port = parsed_part.port
            except ValueError:
                return "<invalid-url>"
            if not parsed_part.hostname or port is None:
                return "<invalid-url>"
            host = parsed_part.hostname
            if ":" in host and not host.startswith("["):
                host = f"[{host}]"
            sanitized_parts.append(f"{host}:{port}{parsed_part.path}")
        return ",".join(sanitized_parts)
    try:
        parsed = urlparse(cleaned)
        port = parsed.port
    except ValueError:
        return "<invalid-url>"
    if not parsed.scheme or not parsed.hostname:
        return "<invalid-url>"
    host = parsed.hostname
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    netloc = f"{host}:{port}" if port is not None else host
    return urlunparse((parsed.scheme.lower(), netloc, parsed.path, "", "", ""))
