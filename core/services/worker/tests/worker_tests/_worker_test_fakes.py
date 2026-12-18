"""Shared fake adapters and recording Temporal worker factories for worker tests."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from types import MappingProxyType
from typing import cast

import pytest
from temporalio.client import Client
from temporalio.worker import Worker

from connections import ConnectionSpec
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryReceipt,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.entities.models import (
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from http_client import HttpResponseSnapshot
from pubsub import ReceivedMessage
from runtime.worker import RuntimeContext, WorkerModuleBundle, WorkerModuleSpec
from seedwork import DomainError, JsonValue, Result, ValidationError
from worker.runner import TemporalWorkerFactories


class _StubConnectionRepo:
    def __init__(self, connections: tuple[ConnectionSpec, ...]) -> None:
        self._connections = connections

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return self._connections


class _StubSecretProvider:
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        if secret_ref not in self._secrets:
            return Result.fail(
                ValidationError(
                    code="SECRET_NOT_FOUND",
                    message=f"Secret '{secret_ref}' not found.",
                )
            )
        return Result.ok(self._secrets[secret_ref])


class _RecordingHttpClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict[str, str]]] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: dict[str, JsonValue] | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        del json_body, content, content_factory, params
        self.calls.append((method, url, dict(headers or {})))
        return Result.ok(
            HttpResponseSnapshot(
                status_code=200,
                body_bytes=b'{"ackId":"OMS-ACK-001"}',
                headers={},
                url=url,
                attempts=1,
            )
        )


class _PassThroughDeliveryExecutor:
    async def execute(
        self,
        request: DeliveryExecutionRequest,
        transport_call: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        transport_res = await transport_call()
        if transport_res.is_err:
            return Result.fail(transport_res.unwrap_err().error)
        outcome = transport_res.unwrap()
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id="ig_dlv_test_001",
                idempotency_key=request.idempotency_key,
                target_system=request.target_system,
                transport=DeliveryTransport.REST,
                http_status_code=outcome.http_status_code,
                external_ack_id=outcome.external_ack_id,
                was_idempotent_replay=False,
            )
        )


def _sample_outage_record() -> MeterEvent:
    now = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)
    return MeterEvent(
        id="ig_mev_test_001",
        external_event_id="EXT-OUT-001",
        meter_serial="MTR-0001",
        service_point_id="SP-0001",
        transformer_id="TX-001",
        feeder_id="FDR-01",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.FEEDER,
        status=MeterEventStatus.OPEN,
        detected_at_utc=now,
    )


@pytest.mark.unit
@pytest.mark.asyncio
def _sample_stream_messages(count: int = 4) -> list[ReceivedMessage]:
    now = datetime(2026, 6, 1, 10, 0, tzinfo=UTC)
    return [
        ReceivedMessage(
            topic="energy.outages.realtime",
            ack_token=f"0:{i}",
            key=f"M-{i}",
            payload_bytes=b'{"x":1}' * 50,
            headers={},
            timestamp_utc=now,
            message_id=f"id-{i}",
            partition=0,
            offset=i,
        )
        for i in range(count)
    ]


@pytest.mark.unit
class _FakeBatchConsumer:
    def __init__(
        self,
        outcomes: list[Result[int, DomainError]],
        *,
        healthy: bool = True,
        on_drained: Callable[[], None] | None = None,
    ) -> None:
        self._outcomes = list(outcomes)
        self._healthy = healthy
        self._on_drained = on_drained
        self.consume_calls = 0

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def health_check(self) -> bool:
        return self._healthy

    async def consume_once(self) -> Result[int, DomainError]:
        self.consume_calls += 1
        if self._outcomes:
            res = self._outcomes.pop(0)
            if not self._outcomes and self._on_drained is not None:
                self._on_drained()
            return res
        if self._on_drained is not None:
            self._on_drained()
        return Result.ok(0)


@pytest.mark.unit
@pytest.mark.asyncio
def _make_stub_worker_module(
    module_name: str,
    *,
    static_egress_slugs: tuple[str, ...] = (),
    egress_rate_limits: Mapping[str, float] | None = None,
    close_log: list[str] | None = None,
    close_exc: BaseException | None = None,
    fail_build: bool = False,
    build_critical_handlers: Callable[[Client], tuple[object, ...]] | None = None,
    discover_egress_slugs_fn: Callable[[object], Awaitable[tuple[str, ...]]] | None = None,
) -> WorkerModuleSpec:
    rate_limits = dict(egress_rate_limits or {})

    def _build_bundle(context: RuntimeContext) -> WorkerModuleBundle:
        _ = context
        if fail_build:
            raise RuntimeError(f"boom in {module_name}")

        async def _close() -> None:
            if close_log is not None:
                close_log.append(module_name)
            if close_exc is not None:
                raise close_exc

        return WorkerModuleBundle(
            module_name=module_name,
            static_egress_slugs=static_egress_slugs,
            egress_rate_limits=MappingProxyType(rate_limits),
            build_critical_handlers=build_critical_handlers,
            discover_egress_slugs_fn=discover_egress_slugs_fn,
            closers=((module_name, _close),),
        )

    return WorkerModuleSpec(
        name=module_name,
        build_bundle=_build_bundle,
    )


def build_recording_worker_factories() -> tuple[
    TemporalWorkerFactories,
    list[tuple[str, float | None]],
]:
    recorded: list[tuple[str, float | None]] = []

    def _record_critical(**_kwargs: object) -> Worker:
        recorded.append(("critical", None))
        return cast("Worker", object())

    def _record_default(**_kwargs: object) -> Worker:
        recorded.append(("default", None))
        return cast("Worker", object())

    def _record_batch(**_kwargs: object) -> Worker:
        recorded.append(("batch", None))
        return cast("Worker", object())

    def _record_egress(**kwargs: object) -> Worker:
        slug = str(kwargs["connection_slug"])
        raw_rps = kwargs.get("max_requests_per_second")
        rps = float(raw_rps) if isinstance(raw_rps, int | float) else None
        recorded.append((f"egress.{slug}", rps))
        return cast("Worker", object())

    return (
        TemporalWorkerFactories(
            critical=_record_critical,
            default=_record_default,
            batch=_record_batch,
            egress=_record_egress,
        ),
        recorded,
    )
