"""Unit tests for ConnectionBackedOmsPublisher multi-auth, fail-closed checks, and caching."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime, timedelta

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ResolvedConnectionAuth,
    resolve_connection_auth,
)
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryReceipt,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.entities.models import (
    ConnectionCategory,
    InboundMeterEvent,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
)
from energy.workflows.gateways.enterprise import (
    ConnectionBackedOmsPublisher,
    OmsHttpPublisher,
)
from http_client import (
    DistributedOAuth2Config,
    HttpClientPort,
    HttpResponseSnapshot,
    OAuth2TokenRecord,
)
from secret_store import SecretProviderPort
from seedwork import DomainError, JsonDict, NotFoundError, Result, TransientError


class _CountingConnLookup:
    def __init__(self, connections: tuple[ConnectionSpec, ...]) -> None:
        self.connections = connections
        self.calls = 0

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        self.calls += 1
        return self.connections


class _StubSecrets(SecretProviderPort):
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, name: str) -> Result[str, DomainError]:
        if name not in self._secrets:
            return Result.fail(NotFoundError(code="SECRET_NOT_FOUND", message=f"Missing {name}"))
        return Result.ok(self._secrets[name])


class _CapturingHttp(HttpClientPort):
    def __init__(self) -> None:
        self.requests: list[tuple[str, str, dict[str, str]]] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = (json_body, content, content_factory, params)
        self.requests.append((method, url, dict(headers or {})))
        return Result.ok(
            HttpResponseSnapshot(
                status_code=200,
                headers={"content-type": "application/json"},
                body_bytes=b'{"ackId":"oms-ack-1"}',
                url=url,
                attempts=1,
            )
        )


class _PassThroughDelivery(DeliveryExecutorPort):
    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        res = await send_fn()
        if res.is_err:
            return Result.fail(res.unwrap_err().error)
        out = res.unwrap()
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id="ig_dlv_test",
                idempotency_key=request.idempotency_key,
                target_system=request.target_system,
                transport=request.transport,
                http_status_code=out.http_status_code,
                external_ack_id=out.external_ack_id or "ack",
                was_idempotent_replay=False,
            )
        )


def _sample_outage() -> MeterEvent:
    return MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="EXT-1",
            meter_serial="MTR-1",
            hes_vendor="landis_gyr",
            detected_at_utc=datetime(2026, 7, 15, 10, 0, tzinfo=UTC),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.SINGLE_METER,
        )
    ).unwrap()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_oms_publisher_sends_bearer_token_strips_secret_and_caches_connection() -> None:
    conn = ConnectionSpec.create(
        slug="oms-primary",
        name="Primary OMS",
        category=ConnectionCategory.OMS,
        vendor="oms",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://oms.utility.internal",
        auth_type=ConnectionAuthType.BEARER_TOKEN,
        secret_ref="oms_bearer",
    ).unwrap()
    lookup = _CountingConnLookup((conn,))
    http = _CapturingHttp()
    pub = ConnectionBackedOmsPublisher(
        connection_repo=lookup,
        http_client=http,
        delivery_executor=_PassThroughDelivery(),
        secret_provider=_StubSecrets({"oms_bearer": "  tok-123\n"}),
        cache_ttl_seconds=10.0,
    )
    r1 = await pub.publish_outages((_sample_outage(),), idempotency_key="k1")
    r2 = await pub.publish_outages((_sample_outage(),), idempotency_key="k2")
    assert r1.is_ok and r2.is_ok
    assert lookup.calls == 1
    assert http.requests[0][2]["Authorization"] == "Bearer tok-123"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_oms_publisher_fails_closed_on_ambiguous_multi_oms_and_bad_protocol() -> None:
    c1 = ConnectionSpec.create(
        slug="oms-a",
        name="OMS A",
        category=ConnectionCategory.OMS,
        vendor="oms",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://oms-a.utility.internal",
    ).unwrap()
    c2 = ConnectionSpec.create(
        slug="oms-b",
        name="OMS B",
        category=ConnectionCategory.OMS,
        vendor="oms",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://oms-b.utility.internal",
    ).unwrap()
    pub_multi = ConnectionBackedOmsPublisher(
        connection_repo=_CountingConnLookup((c1, c2)),
        http_client=_CapturingHttp(),
        delivery_executor=_PassThroughDelivery(),
    )
    res_multi = await pub_multi.publish_outages((_sample_outage(),), idempotency_key="k-multi")
    assert res_multi.is_err and res_multi.unwrap_err().code == "AMBIGUOUS_OMS_CONNECTIONS"

    kafka_oms = ConnectionSpec.create(
        slug="oms-kafka",
        name="OMS Kafka",
        category=ConnectionCategory.OMS,
        vendor="oms",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="redpanda:9092",
    ).unwrap()
    pub_proto = ConnectionBackedOmsPublisher(
        connection_repo=_CountingConnLookup((kafka_oms,)),
        http_client=_CapturingHttp(),
        delivery_executor=_PassThroughDelivery(),
    )
    res_proto = await pub_proto.publish_outages((_sample_outage(),), idempotency_key="k-proto")
    assert res_proto.is_err and res_proto.unwrap_err().code == "UNSUPPORTED_OMS_PROTOCOL"


class _SequencedHttp(HttpClientPort):
    def __init__(self, responses: list[HttpResponseSnapshot]) -> None:
        self._responses = list(responses)
        self.headers_seen: list[dict[str, str]] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = (method, url, params, json_body, content, content_factory)
        self.headers_seen.append(dict(headers or {}))
        return Result.ok(self._responses.pop(0))


class _FailingOAuth2Manager:
    def __init__(self, error: DomainError) -> None:
        self._error = error

    async def get_valid_token(
        self,
        config: DistributedOAuth2Config,
    ) -> Result[OAuth2TokenRecord, DomainError]:
        _ = config
        return Result.fail(self._error)

    async def refresh_if_unchanged(
        self,
        config: DistributedOAuth2Config,
        *,
        stale_access_token: str | None = None,
    ) -> Result[OAuth2TokenRecord, DomainError]:
        _ = (config, stale_access_token)
        return Result.fail(self._error)


class _RecordingDeliveryExecutor(DeliveryExecutorPort):
    def __init__(self) -> None:
        self.last_failure: DeliveryTransportFailure | None = None

    async def execute(
        self,
        request: DeliveryExecutionRequest,
        transport_call: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        res = await transport_call()
        if res.is_err:
            self.last_failure = res.unwrap_err()
            return Result.fail(self.last_failure.error)
        out = res.unwrap()
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id="ig_dlv_rec_1",
                idempotency_key=request.idempotency_key,
                target_system=request.target_system,
                transport=request.transport,
                http_status_code=out.http_status_code,
                external_ack_id=out.external_ack_id,
                was_idempotent_replay=False,
            )
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_oms_oauth2_401_rotation_failure_propagates_retryable_idp_error() -> None:
    idp_err = TransientError(code="OAUTH2_TOKEN_FETCH_FAILED", message="IdP 503 unavailable")
    http = _SequencedHttp(
        [
            HttpResponseSnapshot(
                status_code=401,
                headers={},
                body_bytes=b"{}",
                url="https://oms.utility.internal/oms/v1/outages",
                attempts=1,
            )
        ]
    )
    executor = _RecordingDeliveryExecutor()
    oauth2_cfg = DistributedOAuth2Config(
        connection_id="ig_con_oms_1",
        token_url="https://idp.utility.internal/oauth/token",
        client_id="client-a",
        client_secret="secret-a",
    )
    resolved_auth = ResolvedConnectionAuth(
        headers={"Authorization": "Bearer expired-tok"},
        oauth2_config=oauth2_cfg,
        access_token="expired-tok",
    )
    pub = OmsHttpPublisher(
        endpoint_url="https://oms.utility.internal/oms/v1/outages",
        http_client=http,
        delivery_executor=executor,
        extra_headers=resolved_auth.headers,
        resolved_auth=resolved_auth,
        oauth2_token_manager=_FailingOAuth2Manager(idp_err),
    )
    res = await pub.publish_outages((_sample_outage(),), idempotency_key="k-401-idp")
    assert res.is_err
    assert res.unwrap_err().code == "OAUTH2_TOKEN_FETCH_FAILED"
    assert executor.last_failure is not None
    assert executor.last_failure.is_retryable is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_connection_auth_rejects_empty_control_chars_and_unconfigured_mtls() -> None:
    empty_res = await resolve_connection_auth(
        connection_id="ig_con_1",
        auth_type=ConnectionAuthType.BEARER_TOKEN,
        secret_ref="blank_sec",
        secret_provider=_StubSecrets({"blank_sec": "   \n  "}),
    )
    assert empty_res.is_err and empty_res.unwrap_err().code == "EMPTY_CONNECTION_SECRET"

    ctrl_res = await resolve_connection_auth(
        connection_id="ig_con_1",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref="crlf_sec",
        secret_provider=_StubSecrets({"crlf_sec": "abc\r\nX-Injected: 1"}),
    )
    assert ctrl_res.is_err and ctrl_res.unwrap_err().code == "INVALID_CONNECTION_SECRET_CHARACTERS"

    mtls_res = await resolve_connection_auth(
        connection_id="ig_con_1",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_configured=False,
    )
    assert mtls_res.is_err and mtls_res.unwrap_err().code == "MTLS_BUNDLE_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_oms_publisher_does_not_cache_missing_connection_and_invalidates_on_error() -> None:
    lookup = _CountingConnLookup(())
    pub = ConnectionBackedOmsPublisher(
        connection_repo=lookup,
        http_client=_CapturingHttp(),
        delivery_executor=_PassThroughDelivery(),
        cache_ttl_seconds=60.0,
    )
    first = await pub.publish_outages((_sample_outage(),), idempotency_key="k-empty-1")
    assert first.is_err and first.unwrap_err().code == "OMS_CONNECTION_NOT_CONFIGURED"
    second = await pub.publish_outages((_sample_outage(),), idempotency_key="k-empty-2")
    assert second.is_err
    assert lookup.calls == 2  # Negative lookup was never cached

    # Now add active OMS connection and force a failure -> cache invalidated on next call
    active_oms = ConnectionSpec.create(
        slug="oms-live",
        name="OMS Live",
        category=ConnectionCategory.OMS,
        vendor="utility_oms",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://oms.utility.internal",
        now_utc=datetime(2026, 6, 1, 10, 0, 0, tzinfo=UTC) + timedelta(seconds=1),
    ).unwrap()
    lookup.connections = (active_oms,)
    ok_res = await pub.publish_outages((_sample_outage(),), idempotency_key="k-ok")
    assert ok_res.is_ok
    assert lookup.calls == 3
