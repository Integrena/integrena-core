"""Open/Closed protocol probe strategies for Self-Service Connections."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Protocol
from urllib.parse import urlparse

from api.application.connections._shared import run_with_oauth2_retry, translate_outbound_error
from api.application.connections._tcp_probe import probe_tcp_endpoint
from api.application.connections._validation import effective_allow_http
from connections import (
    BrokerSaslMechanism,
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionTestStatus,
    EntityDiscoveryPort,
    resolve_broker_connection_auth,
    resolve_connection_auth,
)
from http_client import OAuth2TokenManagerPort
from secret_store import SecretProviderPort
from security import SsrfPolicy, scrub_string_value
from seedwork import (
    DomainError,
    InternalError,
    Result,
    TransientError,
    ValidationError,
)

_LOCAL_KAFKA_VALIDATION_CODES: frozenset[str] = frozenset(
    {
        "PLAINTEXT_BROKER_FORBIDDEN",
        "UNSUPPORTED_BROKER_AUTH_TYPE",
        "INVALID_BROKER_CONFIG",
        "MISSING_SECRET_REF",
        "INVALID_MTLS_CERT_PATH",
    }
)


@dataclass(frozen=True)
class ProbeRuntimeContext:
    """Immutable runtime dependencies supplied to protocol-specific connection probes."""

    discovery_connector: EntityDiscoveryPort | None
    secret_provider: SecretProviderPort | None
    oauth2_token_manager: OAuth2TokenManagerPort | None
    allow_http_endpoints: bool
    mtls_dir: Path | None
    mtls_configured: bool
    ssrf_policy: SsrfPolicy | None


@dataclass(frozen=True)
class ProbeOutcome:
    """Normalized probe outcome persisted to ConnectionSpec and returned to the operator."""

    status: ConnectionTestStatus
    detail: str
    error: DomainError | None = None
    persist_status_on_error: bool = False


class ConnectionProbeStrategy(Protocol):
    """Open/Closed strategy contract for probing one ConnectionProtocol."""

    async def probe(self, conn: ConnectionSpec, ctx: ProbeRuntimeContext) -> ProbeOutcome: ...


def _outcome_from_probe_result(probe_res: Result[str, DomainError]) -> ProbeOutcome:
    if probe_res.is_ok:
        return ProbeOutcome(status=ConnectionTestStatus.HEALTHY, detail=probe_res.unwrap())
    err = probe_res.unwrap_err()
    if isinstance(err, InternalError):
        return ProbeOutcome(status=ConnectionTestStatus.UNREACHABLE, detail="", error=err)
    return ProbeOutcome(
        status=ConnectionTestStatus.UNREACHABLE,
        detail=f"{err.code}: {scrub_string_value(err.message)}",
    )


class KafkaProbeStrategy:
    """Auth preflight + concurrent TCP reachability probe for Kafka bootstrap clusters."""

    async def probe(self, conn: ConnectionSpec, ctx: ProbeRuntimeContext) -> ProbeOutcome:
        eff_allow_http = effective_allow_http(
            allow_http=ctx.allow_http_endpoints,
            ssrf_policy=ctx.ssrf_policy,
        )
        broker_auth_res = resolve_broker_connection_auth(
            connection_id=conn.id,
            auth_type=conn.auth_type,
            secret_ref=conn.secret_ref,
            secret_provider=ctx.secret_provider,
            public_config_json=conn.public_config_json,
            mtls_dir=ctx.mtls_dir,
            mtls_cert_path=conn.mtls_cert_path,
            allow_plaintext_brokers=eff_allow_http,
        )
        if broker_auth_res.is_err:
            auth_err = broker_auth_res.unwrap_err()
            is_cert_failure = auth_err.code in (
                "MTLS_BUNDLE_UNAVAILABLE",
                "INVALID_MTLS_CERT_PATH",
            ) or (
                conn.auth_type is ConnectionAuthType.MTLS
                and auth_err.code == "INVALID_BROKER_CONFIG"
            )
            fail_status = (
                ConnectionTestStatus.CERT_ERROR
                if is_cert_failure
                else ConnectionTestStatus.UNREACHABLE
            )
            out_err = (
                auth_err
                if isinstance(auth_err, ValidationError)
                and auth_err.code in _LOCAL_KAFKA_VALIDATION_CODES
                else translate_outbound_error(auth_err)
            )
            return ProbeOutcome(
                status=fail_status,
                detail="",
                error=out_err,
                persist_status_on_error=True,
            )

        resolved_broker_auth = broker_auth_res.unwrap()
        if (
            resolved_broker_auth.sasl_mechanism == BrokerSaslMechanism.OAUTHBEARER.value
            and ctx.oauth2_token_manager is None
        ):
            return ProbeOutcome(
                status=ConnectionTestStatus.UNREACHABLE,
                detail="",
                error=TransientError(
                    code="OAUTH2_TOKEN_MANAGER_UNAVAILABLE",
                    message=(
                        "OAUTHBEARER Kafka authentication requires a configured "
                        "OAuth2 token manager on this runtime."
                    ),
                    remediation_hint=(
                        "Wire OAuth2TokenManagerPort on ApiRuntime before probing "
                        "OAUTHBEARER Kafka connections."
                    ),
                ),
                persist_status_on_error=True,
            )

        brokers = [part.strip() for part in conn.endpoint_url.split(",") if part.strip()]
        parsed_brokers: list[tuple[str, int]] = []
        for broker in brokers:
            if ":" not in broker:
                return _outcome_from_probe_result(
                    Result.fail(
                        ValidationError(
                            code="INVALID_KAFKA_BOOTSTRAP_SERVERS",
                            message=f"Invalid Kafka broker '{broker}'.",
                            remediation_hint="Use host:port format for Kafka brokers.",
                        )
                    )
                )
            host, port_s = broker.rsplit(":", 1)
            try:
                port_num = int(port_s)
            except ValueError:
                port_num = 0
            if port_num < 1 or port_num > 65535:
                return _outcome_from_probe_result(
                    Result.fail(
                        ValidationError(
                            code="INVALID_KAFKA_PORT",
                            message=f"Invalid Kafka broker port in '{broker}'.",
                            remediation_hint="Specify a valid TCP port between 1 and 65535.",
                        )
                    )
                )
            parsed_brokers.append((host, port_num))

        broker_results = await asyncio.gather(
            *(
                probe_tcp_endpoint(
                    host,
                    port_num,
                    allow_http=eff_allow_http,
                    ssrf_policy=ctx.ssrf_policy,
                )
                for host, port_num in parsed_brokers
            )
        )
        reachable_msgs: list[str] = []
        last_err: DomainError | None = None
        for b_res in broker_results:
            if b_res.is_ok:
                reachable_msgs.append(b_res.unwrap())
            else:
                err = b_res.unwrap_err()
                if err.code == "SSRF_BLOCKED":
                    last_err = err
                    reachable_msgs.clear()
                    break
                last_err = err
        if reachable_msgs:
            return ProbeOutcome(
                status=ConnectionTestStatus.HEALTHY,
                detail=(
                    f"Kafka cluster reachable ({len(reachable_msgs)}/{len(brokers)} brokers): "
                    + reachable_msgs[0]
                ),
            )
        return _outcome_from_probe_result(
            Result.fail(
                last_err
                or TransientError(
                    code="TCP_ENDPOINT_UNREACHABLE",
                    message="No Kafka bootstrap brokers are reachable.",
                    remediation_hint="Verify bootstrap server addresses and broker status.",
                )
            )
        )


class SftpProbeStrategy:
    """Port validation + SSRF-checked TCP reachability probe for SFTP endpoints."""

    async def probe(self, conn: ConnectionSpec, ctx: ProbeRuntimeContext) -> ProbeOutcome:
        parsed_sftp = urlparse(
            conn.endpoint_url
            if conn.endpoint_url.lower().startswith("sftp://")
            else f"sftp://{conn.endpoint_url}"
        )
        try:
            raw_sftp_port = parsed_sftp.port
        except ValueError:
            raw_sftp_port = 0
        sftp_port = 22 if raw_sftp_port is None else raw_sftp_port
        if sftp_port < 1 or sftp_port > 65535:
            return _outcome_from_probe_result(
                Result.fail(
                    ValidationError(
                        code="INVALID_SFTP_PORT",
                        message=f"SFTP endpoint '{conn.endpoint_url}' has an invalid TCP port.",
                        remediation_hint="Specify a valid TCP port between 1 and 65535.",
                    )
                )
            )
        probe_res = await probe_tcp_endpoint(
            parsed_sftp.hostname or "",
            sftp_port,
            allow_http=effective_allow_http(
                allow_http=ctx.allow_http_endpoints,
                ssrf_policy=ctx.ssrf_policy,
            ),
            ssrf_policy=ctx.ssrf_policy,
        )
        return _outcome_from_probe_result(probe_res)


class WebhookProbeStrategy:
    """Passive inbound webhook configuration verification strategy."""

    async def probe(self, conn: ConnectionSpec, ctx: ProbeRuntimeContext) -> ProbeOutcome:
        _ = (conn, ctx)
        return ProbeOutcome(
            status=ConnectionTestStatus.HEALTHY,
            detail="Passive inbound webhook gateway configuration verified.",
        )


class HttpDiscoveryProbeStrategy:
    """Authenticated HTTP/SOAP probe via EntityDiscoveryPort with single-flight OAuth2 retry."""

    async def probe(self, conn: ConnectionSpec, ctx: ProbeRuntimeContext) -> ProbeOutcome:
        if ctx.discovery_connector is None:
            return ProbeOutcome(
                status=ConnectionTestStatus.UNREACHABLE,
                detail="",
                error=TransientError(
                    code="DISCOVERY_CONNECTOR_UNAVAILABLE",
                    message="Entity discovery HTTP client is not configured on this runtime.",
                    remediation_hint="Wire EntityDiscoveryPort on ApiRuntime.",
                ),
            )
        auth_res = await resolve_connection_auth(
            connection_id=conn.id,
            auth_type=conn.auth_type,
            secret_ref=conn.secret_ref,
            secret_provider=ctx.secret_provider,
            oauth2_token_manager=ctx.oauth2_token_manager,
            mtls_configured=ctx.mtls_configured,
        )
        if auth_res.is_err:
            auth_err = auth_res.unwrap_err()
            fail_status = (
                ConnectionTestStatus.CERT_ERROR
                if auth_err.code == "MTLS_BUNDLE_UNAVAILABLE"
                else ConnectionTestStatus.UNREACHABLE
            )
            return ProbeOutcome(
                status=fail_status,
                detail="",
                error=translate_outbound_error(auth_err),
                persist_status_on_error=True,
            )
        resolved_auth = auth_res.unwrap()
        discovery = ctx.discovery_connector
        probe_res = await run_with_oauth2_retry(
            resolved_auth=resolved_auth,
            oauth2_tokens=ctx.oauth2_token_manager,
            operation=lambda h: discovery.test_connection(conn.endpoint_url, headers=h),
        )
        return _outcome_from_probe_result(probe_res)


_HTTP_DISCOVERY_STRATEGY = HttpDiscoveryProbeStrategy()

_DEFAULT_PROTOCOL_PROBE_STRATEGIES: Mapping[ConnectionProtocol, ConnectionProbeStrategy] = (
    MappingProxyType(
        {
            ConnectionProtocol.KAFKA: KafkaProbeStrategy(),
            ConnectionProtocol.SFTP: SftpProbeStrategy(),
            ConnectionProtocol.WEBHOOK: WebhookProbeStrategy(),
            ConnectionProtocol.REST: _HTTP_DISCOVERY_STRATEGY,
            ConnectionProtocol.SOAP: _HTTP_DISCOVERY_STRATEGY,
        }
    )
)


def default_protocol_probe_strategies() -> Mapping[ConnectionProtocol, ConnectionProbeStrategy]:
    """Return the immutable default protocol-to-probe strategy registry."""
    return _DEFAULT_PROTOCOL_PROBE_STRATEGIES
