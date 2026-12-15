"""Concrete outbound transport adapters (Kafka/PubSub, pooled HTTPX, ASGI, InMemory) for simulators."""

from __future__ import annotations

import asyncio
import json
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime

import httpx

from pubsub import (
    KafkaMessagePublisher,
    KafkaProducerConfig,
    MessagePublisherPort,
    PubSubEnvelope,
)
from seedwork import DomainError, JsonDict, Result, TransientError
from simulators.common.asgi_transport import AsgiHttpClientAdapter
from simulators.common.ports import (
    ExtractionTriggerReceipt,
    OutageBusPublishReceipt,
    WebhookDeliveryReceipt,
)


@dataclass(frozen=True)
class RecordedWebhookRequest:
    """Captured signed webhook delivery for deterministic in-memory assertions."""

    url: str
    body_bytes: bytes
    headers: dict[str, str]
    record_count: int


@dataclass
class InMemoryOutageBusPublisher:
    """In-memory OutageBusPublisherPort collecting published outage JSON payloads."""

    published_batches: list[tuple[str, tuple[JsonDict, ...], str]] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    async def publish_outage_batch(
        self,
        *,
        topic: str,
        payloads: Sequence[JsonDict],
        correlation_id: str,
    ) -> Result[OutageBusPublishReceipt, DomainError]:
        copied = tuple(dict(item) for item in payloads)
        with self._lock:
            self.published_batches.append((topic, copied, correlation_id))
        return Result.ok(OutageBusPublishReceipt(topic=topic, published_count=len(copied)))

    @property
    def total_events(self) -> int:
        with self._lock:
            return sum(len(batch) for _, batch, _ in self.published_batches)

    def clear(self) -> None:
        with self._lock:
            self.published_batches.clear()


class PubSubOutageBusPublisherAdapter:
    """OutageBusPublisherPort adapter backed by any platform pubsub MessagePublisherPort."""

    def __init__(
        self,
        *,
        publisher: MessagePublisherPort,
        uri_scheme: str = "kafka",
    ) -> None:
        self._publisher = publisher
        self._uri_scheme = uri_scheme.strip().rstrip(":/")

    @property
    def underlying_publisher(self) -> MessagePublisherPort:
        return self._publisher

    async def start(self) -> None:
        await self._publisher.start()

    async def close(self) -> None:
        await self._publisher.close()

    async def publish_outage_batch(
        self,
        *,
        topic: str,
        payloads: Sequence[JsonDict],
        correlation_id: str,
    ) -> Result[OutageBusPublishReceipt, DomainError]:
        now_utc = datetime.now(UTC)
        envelopes: list[PubSubEnvelope] = []
        for idx, item in enumerate(payloads):
            meter_serial = str(item.get("meter_serial") or f"MTR-SIM-{idx + 1:05d}")
            ext_id = str(item.get("external_outage_id") or f"{correlation_id}-{idx + 1:05d}")
            envelopes.append(
                PubSubEnvelope(
                    event_id=ext_id,
                    event_type="energy.outage.last_gasp",
                    payload_bytes=json.dumps(item, separators=(",", ":")).encode("utf-8"),
                    partition_key=meter_serial,
                    correlation_id=correlation_id,
                    produced_at_utc=now_utc,
                )
            )
        destination_uri = f"{self._uri_scheme}://{topic}"
        pub_res = await self._publisher.publish_batch(destination_uri, envelopes)
        if pub_res.is_err:
            return Result.fail(pub_res.unwrap_err())
        return Result.ok(OutageBusPublishReceipt(topic=topic, published_count=len(envelopes)))


def build_kafka_outage_bus_publisher(
    *,
    bootstrap_servers: str,
    client_id: str = "integrena-simulators",
) -> PubSubOutageBusPublisherAdapter:
    """Construct a Kafka-backed OutageBusPublisherPort for local dev simulator runs."""
    kafka_pub = KafkaMessagePublisher(
        KafkaProducerConfig(
            bootstrap_servers=bootstrap_servers,
            client_id=client_id,
        )
    )
    return PubSubOutageBusPublisherAdapter(publisher=kafka_pub, uri_scheme="kafka")


@dataclass
class InMemoryWebhookTransport:
    """In-memory WebhookTransportPort capturing signed webhooks without network I/O."""

    deliveries: list[RecordedWebhookRequest] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    async def send_webhook(
        self,
        *,
        url: str,
        body_bytes: bytes,
        headers: Mapping[str, str],
        record_count: int,
    ) -> Result[WebhookDeliveryReceipt, DomainError]:
        with self._lock:
            self.deliveries.append(
                RecordedWebhookRequest(
                    url=url,
                    body_bytes=body_bytes,
                    headers=dict(headers),
                    record_count=record_count,
                )
            )
        return Result.ok(
            WebhookDeliveryReceipt(url=url, status_code=202, record_count=record_count)
        )

    def clear(self) -> None:
        with self._lock:
            self.deliveries.clear()


class AsgiWebhookTransportAdapter:
    """WebhookTransportPort adapter delivering signed webhooks to an in-process ASGI FastAPI app."""

    def __init__(self, adapter: AsgiHttpClientAdapter) -> None:
        self._adapter = adapter

    async def send_webhook(
        self,
        *,
        url: str,
        body_bytes: bytes,
        headers: Mapping[str, str],
        record_count: int,
    ) -> Result[WebhookDeliveryReceipt, DomainError]:
        res = await self._adapter.request(
            "POST",
            url,
            headers=dict(headers),
            content=body_bytes,
        )
        if res.is_err:
            return Result.fail(res.unwrap_err())
        snap = res.unwrap()
        if snap.status_code < 200 or snap.status_code >= 300:
            return Result.fail(
                TransientError(
                    code="SIM_WEBHOOK_HTTP_ERROR",
                    message=f"Webhook target returned HTTP {snap.status_code}.",
                    remediation_hint="Verify target webhook URL, connection entity ID, and HMAC secret.",
                )
            )
        return Result.ok(
            WebhookDeliveryReceipt(
                url=url,
                status_code=snap.status_code,
                record_count=record_count,
            )
        )


class HttpxWebhookTransportAdapter:
    """Pooled lazy-initialized HTTPX webhook transport with TCP keep-alive reuse & clean shutdown."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 10.0,
        max_connections: int = 32,
        max_keepalive_connections: int = 16,
    ) -> None:
        self._timeout = timeout_seconds
        self._limits = httpx.Limits(
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
        )
        self._client: httpx.AsyncClient | None = None
        self._closed = False
        self._lock = asyncio.Lock()

    async def _acquire_client(self) -> Result[httpx.AsyncClient, DomainError]:
        async with self._lock:
            if self._closed:
                return Result.fail(
                    TransientError(
                        code="SIM_WEBHOOK_TRANSPORT_CLOSED",
                        message="Pooled HTTPX webhook transport has been closed.",
                        remediation_hint="Create a new HttpxWebhookTransportAdapter or avoid sending after shutdown.",
                    )
                )
            if self._client is None or self._client.is_closed:
                self._client = httpx.AsyncClient(timeout=self._timeout, limits=self._limits)
            return Result.ok(self._client)

    async def aclose(self) -> None:
        async with self._lock:
            self._closed = True
            client = self._client
            self._client = None
        if client is not None and not client.is_closed:
            await client.aclose()

    async def send_webhook(
        self,
        *,
        url: str,
        body_bytes: bytes,
        headers: Mapping[str, str],
        record_count: int,
    ) -> Result[WebhookDeliveryReceipt, DomainError]:
        client_res = await self._acquire_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        client = client_res.unwrap()
        try:
            resp = await client.post(url, content=body_bytes, headers=dict(headers))
        except httpx.HTTPError as exc:
            return Result.fail(
                TransientError(
                    code="SIM_WEBHOOK_NETWORK_ERROR",
                    message=f"Webhook HTTP delivery failed: {exc}",
                    remediation_hint="Confirm Integrena API is running and reachable at target_webhook_url.",
                )
            )
        if resp.status_code < 200 or resp.status_code >= 300:
            return Result.fail(
                TransientError(
                    code="SIM_WEBHOOK_HTTP_ERROR",
                    message=f"Webhook target returned HTTP {resp.status_code}.",
                    remediation_hint="Check HMAC secret and entity webhook configuration on Integrena API.",
                )
            )
        return Result.ok(
            WebhookDeliveryReceipt(
                url=url,
                status_code=resp.status_code,
                record_count=record_count,
            )
        )


@dataclass(frozen=True)
class RecordedExtractionRequest:
    """Captured MDM extraction trigger invocation."""

    job_id: str
    meter_serials: tuple[str, ...]
    start_utc: datetime
    end_utc: datetime
    correlation_id: str


@dataclass
class InMemoryExtractionTrigger:
    """In-memory ExtractionTriggerPort for unit/integration verification."""

    requests: list[RecordedExtractionRequest] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    async def trigger_extraction(
        self,
        *,
        meter_serials: tuple[str, ...],
        start_utc: datetime,
        end_utc: datetime,
        correlation_id: str,
    ) -> Result[ExtractionTriggerReceipt, DomainError]:
        with self._lock:
            seq = len(self.requests) + 1
            job_id = f"sim-ext-job-{seq:06d}"
            self.requests.append(
                RecordedExtractionRequest(
                    job_id=job_id,
                    meter_serials=meter_serials,
                    start_utc=start_utc,
                    end_utc=end_utc,
                    correlation_id=correlation_id,
                )
            )
        return Result.ok(ExtractionTriggerReceipt(job_id=job_id, meter_count=len(meter_serials)))

    def clear(self) -> None:
        with self._lock:
            self.requests.clear()
