"""Pure SSRF, URL, Kafka security policy, and mTLS cert-root validation helpers."""

from __future__ import annotations

import ipaddress
from dataclasses import replace
from pathlib import Path
from urllib.parse import urlparse

from connections import (
    BrokerSaslMechanism,
    ConnectionAuthType,
    ConnectionProtocol,
    validate_connection_endpoint_format,
)
from http_client import validate_endpoint_url_format
from security import (
    IpAddress,
    SsrfPolicy,
    evaluate_ip_ssrf_policy,
    is_ambiguous_numeric_hostname,
    normalize_hostname_ascii,
)
from seedwork import DomainError, JsonDict, Result, ValidationError

_ALLOWED_KAFKA_SASL_MECHANISMS: frozenset[str] = frozenset(m.value for m in BrokerSaslMechanism)


def effective_allow_http(*, allow_http: bool, ssrf_policy: SsrfPolicy | None) -> bool:
    """Resolve effective plaintext/HTTP permission from explicit SSRF policy or runtime flag."""
    return ssrf_policy.allow_http if ssrf_policy is not None else allow_http


def effective_ssrf_policy(
    *,
    allow_http: bool,
    ssrf_policy: SsrfPolicy | None,
    dns_timeout_seconds: float | None = None,
) -> SsrfPolicy:
    """Resolve effective SSRF policy, overriding DNS timeout when specified."""
    if ssrf_policy is not None:
        if (
            dns_timeout_seconds is not None
            and dns_timeout_seconds != ssrf_policy.dns_timeout_seconds
        ):
            return replace(ssrf_policy, dns_timeout_seconds=dns_timeout_seconds)
        return ssrf_policy
    return SsrfPolicy(
        allow_private_ips=allow_http,
        allow_loopback=allow_http,
        allow_http=allow_http,
        dns_timeout_seconds=dns_timeout_seconds if dns_timeout_seconds is not None else 5.0,
    )


def validate_ssrf_hostname_and_literal(
    host: str,
    *,
    policy: SsrfPolicy,
) -> Result[tuple[str, IpAddress | None], DomainError]:
    """Validate normalized ASCII hostname, allowlist membership, and IP literal SSRF rules."""
    norm_res = normalize_hostname_ascii(host)
    if norm_res.is_err:
        return Result.fail(norm_res.unwrap_err())
    clean_host = norm_res.unwrap()
    if not policy.allow_loopback and (
        clean_host == "localhost" or clean_host.endswith(".localhost")
    ):
        return Result.fail(
            ValidationError(
                code="SSRF_BLOCKED",
                message=f"Loopback hostname '{clean_host}' is forbidden in non-local Utility Cells.",
                remediation_hint="Use the utility's routable internal/VPC hostname.",
            )
        )
    if policy.allowed_hosts:
        normalized_allowlist: set[str] = set()
        for entry in policy.allowed_hosts:
            entry_res = normalize_hostname_ascii(entry)
            if entry_res.is_ok:
                normalized_allowlist.add(entry_res.unwrap())
        if clean_host not in normalized_allowlist:
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=f"Hostname '{clean_host}' is not in the configured outbound allowlist.",
                    remediation_hint="Register the utility endpoint hostname in the cell allowlist.",
                )
            )
    try:
        literal_ip: IpAddress | None = ipaddress.ip_address(clean_host)
    except ValueError:
        literal_ip = None
    if literal_ip is None and is_ambiguous_numeric_hostname(clean_host):
        return Result.fail(
            ValidationError(
                code="SSRF_BLOCKED",
                message=f"Ambiguous non-standard numeric IP literal '{clean_host}' is forbidden.",
                remediation_hint="Use canonical dotted-quad IPv4, RFC 5952 IPv6, or a DNS hostname.",
            )
        )
    if literal_ip is not None:
        violation = evaluate_ip_ssrf_policy(literal_ip, policy)
        if violation is not None:
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=f"Endpoint IP '{literal_ip}' is forbidden ({violation.value}).",
                    remediation_hint="Do not target loopback, link-local, or cloud metadata IPs.",
                )
            )
    return Result.ok((clean_host, literal_ip))


def check_ssrf_hostname(
    host: str,
    *,
    allow_http: bool = False,
    ssrf_policy: SsrfPolicy | None = None,
) -> DomainError | None:
    """Return a DomainError when ``host`` violates cell SSRF rules."""
    policy = effective_ssrf_policy(allow_http=allow_http, ssrf_policy=ssrf_policy)
    res = validate_ssrf_hostname_and_literal(host, policy=policy)
    return res.unwrap_err() if res.is_err else None


def validate_kafka_create_or_update_policy(
    protocol: ConnectionProtocol,
    auth_type: ConnectionAuthType,
    public_config_json: JsonDict | None,
    *,
    allow_http: bool,
) -> Result[None, DomainError]:
    """Enforce cell plaintext-broker and SASL mechanism policy at Create/Update time."""
    if protocol is not ConnectionProtocol.KAFKA:
        return Result.ok(None)
    if not allow_http and auth_type in (
        ConnectionAuthType.NONE,
        ConnectionAuthType.SASL_PLAINTEXT,
    ):
        return Result.fail(
            ValidationError(
                code="PLAINTEXT_BROKER_FORBIDDEN",
                message=(
                    f"Plaintext Kafka auth_type '{auth_type.value}' is forbidden in non-local Utility Cells."
                ),
                remediation_hint="Use MTLS or SASL_SSL for staging/production Kafka connections.",
            )
        )
    if public_config_json is not None and "sasl_mechanism" in public_config_json:
        raw_mech = public_config_json.get("sasl_mechanism")
        if raw_mech is not None and (
            not isinstance(raw_mech, str)
            or raw_mech.strip().upper() not in _ALLOWED_KAFKA_SASL_MECHANISMS
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=(
                        "public_config_json.sasl_mechanism must be one of "
                        "PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, or OAUTHBEARER."
                    ),
                    remediation_hint=(
                        "Specify a supported Kafka SASL mechanism in public_config_json."
                    ),
                )
            )
    return Result.ok(None)


def validate_connection_url(
    url: str,
    *,
    allow_http: bool,
    protocol: ConnectionProtocol = ConnectionProtocol.REST,
    ssrf_policy: SsrfPolicy | None = None,
) -> Result[str, DomainError]:
    """Validate protocol-specific endpoint syntax, HTTPS enforcement, and SSRF policy."""
    eff_allow_http = effective_allow_http(allow_http=allow_http, ssrf_policy=ssrf_policy)
    if protocol in (ConnectionProtocol.KAFKA, ConnectionProtocol.SFTP):
        fmt_res = validate_connection_endpoint_format(protocol, url)
        if fmt_res.is_err:
            return Result.fail(fmt_res.unwrap_err())
        cleaned = fmt_res.unwrap()
        if protocol is ConnectionProtocol.KAFKA:
            for broker in cleaned.split(","):
                host = broker.rsplit(":", 1)[0]
                ssrf_err = check_ssrf_hostname(
                    host,
                    allow_http=eff_allow_http,
                    ssrf_policy=ssrf_policy,
                )
                if ssrf_err is not None:
                    return Result.fail(ssrf_err)
        else:
            parsed_sftp = urlparse(
                cleaned if cleaned.lower().startswith("sftp://") else f"sftp://{cleaned}"
            )
            ssrf_err = check_ssrf_hostname(
                parsed_sftp.hostname or "",
                allow_http=eff_allow_http,
                ssrf_policy=ssrf_policy,
            )
            if ssrf_err is not None:
                return Result.fail(ssrf_err)
        return Result.ok(cleaned)

    try:
        cleaned = validate_endpoint_url_format(url, field_name="endpoint_url")
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message=str(exc),
                remediation_hint="Provide a valid URL (e.g. https://hes.utility.internal/api).",
            )
        )
    if not eff_allow_http and cleaned.lower().startswith("http://"):
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message="Non-local utility connections must use HTTPS.",
                remediation_hint="Change the endpoint scheme from http:// to https://.",
            )
        )
    parsed = urlparse(cleaned)
    ssrf_err = check_ssrf_hostname(
        parsed.hostname or "",
        allow_http=eff_allow_http,
        ssrf_policy=ssrf_policy,
    )
    if ssrf_err is not None:
        return Result.fail(ssrf_err)
    return Result.ok(cleaned)


def validate_cert_root_containment(
    mtls_cert_path: str | None,
    *,
    allowed_cert_root: Path | None,
) -> Result[None, DomainError]:
    """Verify a validated relative mTLS cert path remains strictly under ``allowed_cert_root``."""
    if mtls_cert_path is None or allowed_cert_root is None:
        return Result.ok(None)
    try:
        root_resolved = allowed_cert_root.resolve(strict=False)
        candidate_raw = root_resolved / mtls_cert_path
        try:
            candidate_resolved = candidate_raw.resolve(strict=True)
        except FileNotFoundError:
            candidate_resolved = candidate_raw.resolve(strict=False)
    except (OSError, RuntimeError):
        return Result.fail(
            ValidationError(
                code="INVALID_MTLS_CERT_PATH",
                message="mTLS certificate path could not be resolved safely (e.g. symlink loop).",
                remediation_hint="Provide a valid relative path inside the cell's mounted mTLS directory.",
            )
        )
    if not candidate_resolved.is_relative_to(root_resolved):
        return Result.fail(
            ValidationError(
                code="INVALID_MTLS_CERT_PATH",
                message="mTLS certificate path escapes the configured mTLS root directory.",
                remediation_hint="Provide a relative path inside the cell's mounted mTLS directory.",
            )
        )
    return Result.ok(None)
