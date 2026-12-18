"""Unit tests for ConnectionBrokerPool, KafkaConnectionBuilder, and broker SSRF guards."""

from __future__ import annotations

import asyncio
import ipaddress
import time
from collections.abc import Sequence

import pytest
from confluent_kafka import KafkaException

from pubsub import (
    BatchConsumerPort,
    BatchDisposition,
    BatchMessageHandler,
    BrokerAuthMode,
    BrokerConnectionProfile,
    ConnectionBrokerPool,
    KafkaConnectionBuilder,
    MessagePublisherPort,
    OAuthBearerToken,
    OAuthTokenProviderPort,
    PublishReceipt,
    PubSubEnvelope,
    ReceivedMessage,
    SchemaValidatorPort,
    validate_broker_endpoints_ssrf,
)
from security import IpAddress, SsrfPolicy, validate_target_url
from seedwork import DomainError, Result, TransientError, ValidationError


class _StaticResolver:
    def __init__(self, mapping: dict[str, tuple[IpAddress, ...]]) -> None:
        self._mapping = mapping

    async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        if hostname not in self._mapping:
            raise OSError(f"unresolvable host {hostname}")
        return self._mapping[hostname]


class _StaticOAuthProvider:
    async def token(self) -> OAuthBearerToken:
        return OAuthBearerToken(access_token="tok-abc", expires_at_epoch=time.time() + 600.0)


class _FakeExternalPublisher(MessagePublisherPort):
    def __init__(
        self,
        *,
        tag: str,
        fail_start: bool = False,
        close_gate: asyncio.Event | None = None,
    ) -> None:
        self.tag = tag
        self.fail_start = fail_start
        self.close_gate = close_gate
        self.started = 0
        self.closed = 0
        self.published: list[tuple[str, PubSubEnvelope]] = []

    async def start(self) -> None:
        if self.fail_start:
            raise OSError("broker handshake failed")
        self.started += 1

    async def publish(
        self, destination_uri: str, envelope: PubSubEnvelope
    ) -> Result[PublishReceipt, DomainError]:
        if self.closed > 0:
            return Result.fail(
                TransientError(code="PRODUCER_CLOSED", message="use-after-close detected")
            )
        self.published.append((destination_uri, envelope))
        return Result.ok(
            PublishReceipt(
                destination_uri=destination_uri,
                topic="ext.topic",
                message_id=f"{self.tag}:0:{len(self.published)}",
                broker_ref=f"0:{len(self.published)}",
                partition=0,
                offset=len(self.published),
            )
        )

    async def publish_batch(
        self, destination_uri: str, envelopes: Sequence[PubSubEnvelope]
    ) -> Result[tuple[PublishReceipt, ...], DomainError]:
        receipts: list[PublishReceipt] = []
        for env in envelopes:
            res = await self.publish(destination_uri, env)
            if res.is_err:
                return Result.fail(res.unwrap_err())
            receipts.append(res.unwrap())
        return Result.ok(tuple(receipts))

    async def flush(self) -> None:
        return None

    async def close(self) -> None:
        if self.close_gate is not None:
            await self.close_gate.wait()
        self.closed += 1


class _FakeExternalConsumer(BatchConsumerPort):
    def __init__(self, *, source_uri: str, group_id: str) -> None:
        self.source_uri = source_uri
        self.group_id = group_id

    async def start(self) -> None:
        return None

    async def consume_once(self) -> Result[int, DomainError]:
        return Result.ok(0)

    async def stop(self) -> None:
        return None

    async def health_check(self) -> bool:
        return True


class _FakeKafkaBuilder:
    def __init__(self, *, fail_start_once: bool = False) -> None:
        self.fail_start_once = fail_start_once
        self.built_publishers: list[_FakeExternalPublisher] = []
        self.built_consumers: list[_FakeExternalConsumer] = []

    @property
    def scheme(self) -> str:
        return "kafka"

    def build_publisher(
        self,
        profile: BrokerConnectionProfile,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> Result[MessagePublisherPort, DomainError]:
        _ = (schema_validator, oauth_token_provider)
        should_fail = self.fail_start_once
        self.fail_start_once = False
        pub = _FakeExternalPublisher(
            tag=f"{profile.connection_id}-{len(self.built_publishers) + 1}",
            fail_start=should_fail,
        )
        self.built_publishers.append(pub)
        return Result.ok(pub)

    def build_consumer(
        self,
        profile: BrokerConnectionProfile,
        *,
        source_uri: str,
        group_id: str,
        handler: BatchMessageHandler,
        dlq_publisher: MessagePublisherPort | None = None,
        dlq_destination_uri: str | None = None,
        max_batch_size: int = 1000,
        max_batch_wait_ms: int = 200,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> Result[BatchConsumerPort, DomainError]:
        _ = (
            profile,
            handler,
            dlq_publisher,
            dlq_destination_uri,
            max_batch_size,
            max_batch_wait_ms,
            oauth_token_provider,
        )
        cons = _FakeExternalConsumer(source_uri=source_uri, group_id=group_id)
        self.built_consumers.append(cons)
        return Result.ok(cons)


def _public_resolver() -> _StaticResolver:
    return _StaticResolver(
        {
            "broker1.partner.example": (ipaddress.ip_address("93.184.216.34"),),
            "broker2.partner.example": (ipaddress.ip_address("93.184.216.35"),),
            "broker3.partner.example": (ipaddress.ip_address("93.184.216.36"),),
            "imds.evil.example": (ipaddress.ip_address("169.254.169.254"),),
            "private.internal.example": (ipaddress.ip_address("10.0.1.5"),),
        }
    )


@pytest.mark.unit
def test_broker_connection_profile_redacts_secrets_from_repr() -> None:
    profile = BrokerConnectionProfile(
        connection_id="ig_conn_1",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        auth_mode=BrokerAuthMode.SASL_SSL,
        sasl_mechanism="SCRAM-SHA-512",
        username="svc-partner",
        password="super-secret-password",
        auth_fingerprint="oauth-secret-digest",
        key_password="private-key-passphrase",
    )
    rendered = repr(profile)
    assert "super-secret-password" not in rendered
    assert "oauth-secret-digest" not in rendered
    assert "private-key-passphrase" not in rendered


@pytest.mark.unit
def test_broker_connection_profile_fingerprint_changes_on_secret_rotation() -> None:
    p1 = BrokerConnectionProfile(
        connection_id="ig_conn_1",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        auth_mode=BrokerAuthMode.SASL_SSL,
        sasl_mechanism="OAUTHBEARER",
        auth_fingerprint="fp-v1",
    )
    p2 = BrokerConnectionProfile(
        connection_id="ig_conn_1",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        auth_mode=BrokerAuthMode.SASL_SSL,
        sasl_mechanism="OAUTHBEARER",
        auth_fingerprint="fp-v2",
    )
    assert p1.config_fingerprint != p2.config_fingerprint


@pytest.mark.unit
def test_kafka_connection_builder_validates_auth_modes() -> None:
    builder = KafkaConnectionBuilder()
    oauth_profile = BrokerConnectionProfile(
        connection_id="ig_conn_oauth",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        auth_mode=BrokerAuthMode.SASL_SSL,
        sasl_mechanism="OAUTHBEARER",
    )
    missing_oauth = builder.build_publisher(oauth_profile)
    assert missing_oauth.is_err
    assert missing_oauth.unwrap_err().code == "OAUTH2_TOKEN_MANAGER_UNAVAILABLE"

    ok_pub = builder.build_publisher(oauth_profile, oauth_token_provider=_StaticOAuthProvider())
    assert ok_pub.is_ok

    async def _noop_handler(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.ack_all()

    ok_cons = builder.build_consumer(
        oauth_profile,
        source_uri="kafka://partner.responses",
        group_id="g-ext",
        handler=_noop_handler,
        oauth_token_provider=_StaticOAuthProvider(),
    )
    assert ok_cons.is_ok

    bad_mtls = builder.build_publisher(
        BrokerConnectionProfile(
            connection_id="ig_conn_mtls",
            scheme="kafka",
            endpoints="broker1.partner.example:9093",
            auth_mode=BrokerAuthMode.MTLS,
        )
    )
    assert bad_mtls.is_err
    assert bad_mtls.unwrap_err().code == "INVALID_BROKER_CONFIG"


@pytest.mark.unit
async def test_broker_pool_defers_close_until_in_flight_lease_exits_on_rotation() -> None:
    builder = _FakeKafkaBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
    )
    prof_v1 = BrokerConnectionProfile(
        connection_id="ig_conn_rot",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        auth_mode=BrokerAuthMode.SASL_SSL,
        sasl_mechanism="PLAIN",
        username="u1",
        password="p1",
    )
    prof_v2 = BrokerConnectionProfile(
        connection_id="ig_conn_rot",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        auth_mode=BrokerAuthMode.SASL_SSL,
        sasl_mechanism="PLAIN",
        username="u1",
        password="p2",
    )
    lease_v1_acquired = asyncio.Event()
    release_v1 = asyncio.Event()

    async def _holder_v1() -> None:
        async with pool.acquire_publisher(prof_v1) as res_v1:
            pub_v1 = res_v1.unwrap()
            lease_v1_acquired.set()
            await release_v1.wait()
            env = PubSubEnvelope.create(event_type="cmd.test", payload_bytes=b"{}").unwrap()
            pub_res = await pub_v1.publish("kafka://ext.topic", env)
            assert pub_res.is_ok

    holder_task = asyncio.create_task(_holder_v1())
    await lease_v1_acquired.wait()

    async with pool.acquire_publisher(prof_v2) as res_v2:
        pub_v2 = res_v2.unwrap()
        assert pub_v2 is builder.built_publishers[1]
        # Old publisher MUST NOT be closed while v1 lease is still in flight!
        assert builder.built_publishers[0].closed == 0

    release_v1.set()
    await holder_task
    assert builder.built_publishers[0].closed == 1
    assert builder.built_publishers[1].closed == 0
    await pool.aclose()
    assert builder.built_publishers[1].closed == 1


@pytest.mark.unit
async def test_broker_pool_blocks_imds_private_loopback_ips() -> None:
    builder = _FakeKafkaBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(allow_private_ips=False, allow_loopback=False),
        host_resolver=_public_resolver(),
    )
    for bad_endpoint in (
        "imds.evil.example:9092",
        "169.254.169.254:9092",
        "private.internal.example:9092",
        "127.0.0.1:9092",
        "0x7f000001:9092",
    ):
        prof = BrokerConnectionProfile(
            connection_id="ig_conn_ssrf",
            scheme="kafka",
            endpoints=bad_endpoint,
        )
        async with pool.acquire_publisher(prof) as res:
            assert res.is_err
            assert res.unwrap_err().code == "SSRF_BLOCKED"
    assert builder.built_publishers == []


@pytest.mark.unit
async def test_broker_pool_evicts_idle_lru_entry_before_in_flight_entry() -> None:
    builder = _FakeKafkaBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
        max_cached_connections=2,
    )
    p1 = BrokerConnectionProfile(
        connection_id="conn-1", scheme="kafka", endpoints="broker1.partner.example:9093"
    )
    p2 = BrokerConnectionProfile(
        connection_id="conn-2", scheme="kafka", endpoints="broker2.partner.example:9093"
    )
    p3 = BrokerConnectionProfile(
        connection_id="conn-3", scheme="kafka", endpoints="broker3.partner.example:9093"
    )

    # Populate conn-2 as idle first, then hold conn-1 active while acquiring conn-3.
    async with pool.acquire_publisher(p1) as r1:
        assert r1.is_ok
        async with pool.acquire_publisher(p2) as r2:
            assert r2.is_ok
        # Now conn-1 is in-flight (oldest LRU), conn-2 is idle (newer LRU).
        async with pool.acquire_publisher(p3) as r3:
            assert r3.is_ok
            # Idle conn-2 must be evicted instead of active conn-1.
            assert builder.built_publishers[1].closed == 1
            assert builder.built_publishers[0].closed == 0
            assert set(pool.cached_connection_ids) == {"conn-1", "conn-3"}

    await pool.aclose()


@pytest.mark.unit
async def test_broker_pool_does_not_cache_failed_start() -> None:
    builder = _FakeKafkaBuilder(fail_start_once=True)
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
    )
    profile = BrokerConnectionProfile(
        connection_id="conn-flaky", scheme="kafka", endpoints="broker1.partner.example:9093"
    )
    async with pool.acquire_publisher(profile) as first:
        assert first.is_err
        assert first.unwrap_err().code == "BROKER_PUBLISHER_START_FAILED"
    assert pool.cached_connection_ids == ()
    assert builder.built_publishers[0].closed == 1

    async with pool.acquire_publisher(profile) as second:
        assert second.is_ok
        assert second.unwrap() is builder.built_publishers[1]
    await pool.aclose()


@pytest.mark.unit
async def test_broker_pool_build_consumer_validates_ssrf_without_pooling() -> None:
    builder = _FakeKafkaBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
    )

    async def _noop_handler(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.ack_all()

    blocked = await pool.build_consumer(
        BrokerConnectionProfile(
            connection_id="conn-bad", scheme="kafka", endpoints="imds.evil.example:9092"
        ),
        source_uri="kafka://partner.responses",
        group_id="g1",
        handler=_noop_handler,
    )
    assert blocked.is_err
    assert blocked.unwrap_err().code == "SSRF_BLOCKED"

    ok = await pool.build_consumer(
        BrokerConnectionProfile(
            connection_id="conn-ok", scheme="kafka", endpoints="broker1.partner.example:9093"
        ),
        source_uri="kafka://partner.responses",
        group_id="g1",
        handler=_noop_handler,
    )
    assert ok.is_ok
    assert len(builder.built_consumers) == 1
    assert pool.cached_connection_ids == ()
    await pool.aclose()


@pytest.mark.unit
async def test_broker_pool_catches_kafka_exception_during_start() -> None:
    class _KafkaExcPublisher(_FakeExternalPublisher):
        async def start(self) -> None:
            raise KafkaException("librdkafka init error")

    class _KafkaExcBuilder(_FakeKafkaBuilder):
        def build_publisher(
            self,
            profile: BrokerConnectionProfile,
            *,
            schema_validator: SchemaValidatorPort | None = None,
            oauth_token_provider: OAuthTokenProviderPort | None = None,
        ) -> Result[MessagePublisherPort, DomainError]:
            _ = (schema_validator, oauth_token_provider)
            pub = _KafkaExcPublisher(tag=profile.connection_id)
            self.built_publishers.append(pub)
            return Result.ok(pub)

    builder = _KafkaExcBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
    )
    prof = BrokerConnectionProfile(
        connection_id="conn-kexc", scheme="kafka", endpoints="broker1.partner.example:9093"
    )
    async with pool.acquire_publisher(prof) as res:
        assert res.is_err
        assert isinstance(res.unwrap_err(), TransientError)
        assert res.unwrap_err().code == "BROKER_PUBLISHER_START_FAILED"
    assert builder.built_publishers[0].closed == 1
    assert pool.cached_connection_ids == ()
    await pool.aclose()


@pytest.mark.unit
async def test_broker_pool_closes_publisher_when_start_cancelled() -> None:
    start_entered = asyncio.Event()

    class _HangingStartPublisher(_FakeExternalPublisher):
        async def start(self) -> None:
            start_entered.set()
            await asyncio.sleep(30.0)

    class _HangingBuilder(_FakeKafkaBuilder):
        def build_publisher(
            self,
            profile: BrokerConnectionProfile,
            *,
            schema_validator: SchemaValidatorPort | None = None,
            oauth_token_provider: OAuthTokenProviderPort | None = None,
        ) -> Result[MessagePublisherPort, DomainError]:
            _ = (schema_validator, oauth_token_provider)
            pub = _HangingStartPublisher(tag=profile.connection_id)
            self.built_publishers.append(pub)
            return Result.ok(pub)

    builder = _HangingBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
    )
    prof = BrokerConnectionProfile(
        connection_id="conn-cancel-start", scheme="kafka", endpoints="broker1.partner.example:9093"
    )

    async def _run() -> None:
        async with pool.acquire_publisher(prof):
            return None

    task = asyncio.create_task(_run())
    await start_entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert builder.built_publishers[0].closed == 1
    assert pool.cached_connection_ids == ()
    await pool.aclose()


@pytest.mark.unit
async def test_broker_pool_releases_lease_when_cancelled_during_stale_close() -> None:
    stale_close_started = asyncio.Event()
    release_stale_close = asyncio.Event()

    class _SlowCloseBuilder(_FakeKafkaBuilder):
        def build_publisher(
            self,
            profile: BrokerConnectionProfile,
            *,
            schema_validator: SchemaValidatorPort | None = None,
            oauth_token_provider: OAuthTokenProviderPort | None = None,
        ) -> Result[MessagePublisherPort, DomainError]:
            _ = (schema_validator, oauth_token_provider)
            idx = len(self.built_publishers)
            if idx == 0:

                class _SlowFirst(_FakeExternalPublisher):
                    async def close(self) -> None:
                        stale_close_started.set()
                        await release_stale_close.wait()
                        await super().close()

                pub: _FakeExternalPublisher = _SlowFirst(tag="v1")
            else:
                pub = _FakeExternalPublisher(tag="v2")
            self.built_publishers.append(pub)
            return Result.ok(pub)

    builder = _SlowCloseBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
    )
    p1 = BrokerConnectionProfile(
        connection_id="conn-cancel-stale",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        auth_fingerprint="v1",
    )
    p2 = BrokerConnectionProfile(
        connection_id="conn-cancel-stale",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        auth_fingerprint="v2",
    )
    async with pool.acquire_publisher(p1) as r1:
        assert r1.is_ok

    async def _rotate() -> None:
        async with pool.acquire_publisher(p2):
            return None

    rot_task = asyncio.create_task(_rotate())
    await stale_close_started.wait()
    rot_task.cancel()
    release_stale_close.set()
    with pytest.raises(asyncio.CancelledError):
        await rot_task

    # New v2 entry must NOT have pinned in_flight=1, so aclose() closes it immediately.
    await pool.aclose()
    assert builder.built_publishers[1].closed == 1


@pytest.mark.unit
async def test_broker_pool_invalidate_cas_preserves_newer_publisher() -> None:
    builder = _FakeKafkaBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
    )
    p1 = BrokerConnectionProfile(
        connection_id="conn-cas",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        auth_fingerprint="v1",
    )
    p2 = BrokerConnectionProfile(
        connection_id="conn-cas",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        auth_fingerprint="v2",
    )
    async with pool.acquire_publisher(p1) as r1:
        pub_v1 = r1.unwrap()
    async with pool.acquire_publisher(p2) as r2:
        pub_v2 = r2.unwrap()

    # Stale CAS invalidate referencing pub_v1 must NOT evict healthy pub_v2.
    await pool.invalidate("conn-cas", expected_publisher=pub_v1)
    assert pool.cached_connection_ids == ("conn-cas",)
    assert builder.built_publishers[1].closed == 0

    # Matching CAS invalidate evicts and closes pub_v2.
    await pool.invalidate("conn-cas", expected_publisher=pub_v2)
    assert not pool.cached_connection_ids
    assert builder.built_publishers[1].closed == 1
    await pool.aclose()


@pytest.mark.unit
async def test_broker_pool_returns_transient_error_after_aclose() -> None:
    builder = _FakeKafkaBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
    )
    await pool.aclose()
    prof = BrokerConnectionProfile(
        connection_id="conn-after-close", scheme="kafka", endpoints="broker1.partner.example:9093"
    )
    async with pool.acquire_publisher(prof) as res:
        assert res.is_err
        assert isinstance(res.unwrap_err(), TransientError)
        assert res.unwrap_err().code == "BROKER_POOL_CLOSED"


@pytest.mark.unit
async def test_broker_ssrf_maps_dns_timeout_to_transient_error() -> None:
    class _TimeoutResolver:
        async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
            _ = hostname
            raise TimeoutError("dns timed out")

    res = await validate_broker_endpoints_ssrf(
        "broker1.partner.example:9093",
        policy=SsrfPolicy(),
        resolver=_TimeoutResolver(),
    )
    assert res.is_err
    assert isinstance(res.unwrap_err(), TransientError)
    assert res.unwrap_err().code == "BROKER_DNS_RESOLUTION_FAILED"


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_endpoints",
    [
        "broker1.partner.example:9092,,",
        "broker1.partner.example:9092?foo=1",
        "broker1.partner.example:9092#frag",
        "broker 1.utility.example:9092",
    ],
)
async def test_broker_ssrf_rejects_malformed_bootstrap_segments(bad_endpoints: str) -> None:
    res = await validate_broker_endpoints_ssrf(
        bad_endpoints,
        policy=SsrfPolicy(),
        resolver=_public_resolver(),
    )
    assert res.is_err
    assert isinstance(res.unwrap_err(), ValidationError)
    assert res.unwrap_err().code == "INVALID_BROKER_CONFIG"


@pytest.mark.unit
async def test_broker_ssrf_supports_bracketed_ipv6_in_allowed_hosts() -> None:
    policy = SsrfPolicy.from_cell_config(
        allow_http=False,
        allow_loopback=False,
        allow_private_ips=True,
        allowed_hosts=("[2001:4860:4860::8888]",),
    )
    ok = await validate_broker_endpoints_ssrf(
        "[2001:4860:4860::8888]:9093",
        policy=policy,
        resolver=_public_resolver(),
    )
    assert ok.is_ok
    http_ok = validate_target_url("https://[2001:4860:4860:0::8888]/api", policy=policy)
    assert http_ok.is_ok


@pytest.mark.unit
async def test_broker_ssrf_blocks_imds_even_with_allow_private_ips() -> None:
    imds_policy = SsrfPolicy.from_cell_config(
        allow_http=False,
        allow_loopback=False,
        allow_private_ips=True,
    )
    imds = await validate_broker_endpoints_ssrf(
        "169.254.169.254:9092",
        policy=imds_policy,
        resolver=_public_resolver(),
    )
    assert imds.is_err
    assert imds.unwrap_err().code == "SSRF_BLOCKED"


@pytest.mark.unit
async def test_broker_pool_releases_locks_before_yielding_error_result() -> None:
    builder = _FakeKafkaBuilder(fail_start_once=True)
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
    )
    prof = BrokerConnectionProfile(
        connection_id="conn-no-deadlock", scheme="kafka", endpoints="broker1.partner.example:9093"
    )
    async with pool.acquire_publisher(prof) as res:
        assert res.is_err
        # Must NOT deadlock on _pool_lock or conn_lock when caller reacts inside async with block!
        await asyncio.wait_for(pool.invalidate("conn-no-deadlock"), timeout=1.0)
        await asyncio.wait_for(pool.aclose(), timeout=1.0)


@pytest.mark.unit
async def test_broker_pool_aclose_closes_all_publishers_under_cancellation() -> None:
    first_close_started = asyncio.Event()
    allow_close = asyncio.Event()

    class _SlowCloseAllBuilder(_FakeKafkaBuilder):
        def build_publisher(
            self,
            profile: BrokerConnectionProfile,
            *,
            schema_validator: SchemaValidatorPort | None = None,
            oauth_token_provider: OAuthTokenProviderPort | None = None,
        ) -> Result[MessagePublisherPort, DomainError]:
            _ = (schema_validator, oauth_token_provider)

            class _SlowPub(_FakeExternalPublisher):
                async def close(self) -> None:
                    first_close_started.set()
                    await allow_close.wait()
                    await super().close()

            pub = _SlowPub(tag=profile.connection_id)
            self.built_publishers.append(pub)
            return Result.ok(pub)

    builder = _SlowCloseAllBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_public_resolver(),
    )
    p1 = BrokerConnectionProfile(
        connection_id="conn-c1", scheme="kafka", endpoints="broker1.partner.example:9093"
    )
    p2 = BrokerConnectionProfile(
        connection_id="conn-c2", scheme="kafka", endpoints="broker2.partner.example:9093"
    )
    async with pool.acquire_publisher(p1):
        pass
    async with pool.acquire_publisher(p2):
        pass

    close_task = asyncio.create_task(pool.aclose())
    await first_close_started.wait()
    close_task.cancel()
    allow_close.set()
    with pytest.raises(asyncio.CancelledError):
        await close_task
    await asyncio.sleep(0)
    assert builder.built_publishers[0].closed == 1
    assert builder.built_publishers[1].closed == 1


@pytest.mark.unit
async def test_broker_pool_build_consumer_fails_closed_when_closed_during_dns() -> None:
    dns_entered = asyncio.Event()
    dns_release = asyncio.Event()

    class _SlowResolver:
        async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
            _ = hostname
            dns_entered.set()
            await dns_release.wait()
            return (ipaddress.ip_address("93.184.216.34"),)

    builder = _FakeKafkaBuilder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_SlowResolver(),
    )

    async def _noop_handler(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.ack_all()

    build_task = asyncio.create_task(
        pool.build_consumer(
            BrokerConnectionProfile(
                connection_id="conn-race", scheme="kafka", endpoints="broker1.partner.example:9093"
            ),
            source_uri="kafka://partner.responses",
            group_id="g1",
            handler=_noop_handler,
        )
    )
    await dns_entered.wait()
    await pool.aclose()
    dns_release.set()
    res = await build_task
    assert res.is_err
    assert res.unwrap_err().code == "BROKER_POOL_CLOSED"


@pytest.mark.unit
def test_broker_profile_fingerprint_includes_client_id_prefix() -> None:
    p1 = BrokerConnectionProfile(
        connection_id="c1",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        client_id_prefix="worker-a",
    )
    p2 = BrokerConnectionProfile(
        connection_id="c1",
        scheme="kafka",
        endpoints="broker1.partner.example:9093",
        client_id_prefix="worker-b",
    )
    assert p1.config_fingerprint != p2.config_fingerprint


@pytest.mark.unit
def test_publish_receipt_rejects_empty_required_fields() -> None:
    with pytest.raises(ValueError, match="topic"):
        PublishReceipt(
            destination_uri="kafka://t",
            topic=" ",
            message_id="m1",
            broker_ref="0:1",
        )
    with pytest.raises(ValueError, match="message_id"):
        PublishReceipt(
            destination_uri="kafka://t",
            topic="t",
            message_id="",
            broker_ref="0:1",
        )
