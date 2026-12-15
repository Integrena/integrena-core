"""Hexagonal outbound and component simulator Protocols returning Result[T, DomainError]."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from seedwork import DomainError, JsonDict, Result
from simulators.common.operating_mode import (
    ComponentModeUpdate,
    ComponentStatusSnapshot,
    ComponentTickResult,
    UtilityComponentKind,
)


@dataclass(frozen=True)
class OutageBusPublishReceipt:
    """Receipt returned after publishing a batch of outage events to the event bus."""

    topic: str
    published_count: int


class OutageBusPublisherPort(Protocol):
    """Outbound port for HES simulators publishing Last-Gasp outage events to Kafka/EventBus."""

    async def publish_outage_batch(
        self,
        *,
        topic: str,
        payloads: Sequence[JsonDict],
        correlation_id: str,
    ) -> Result[OutageBusPublishReceipt, DomainError]: ...


@dataclass(frozen=True)
class WebhookDeliveryReceipt:
    """Receipt returned after delivering a signed webhook HTTP POST."""

    url: str
    status_code: int
    record_count: int


class WebhookTransportPort(Protocol):
    """Outbound port for CIS/GIS/EAM simulators pushing HMAC-signed webhooks."""

    async def send_webhook(
        self,
        *,
        url: str,
        body_bytes: bytes,
        headers: Mapping[str, str],
        record_count: int,
    ) -> Result[WebhookDeliveryReceipt, DomainError]: ...


@dataclass(frozen=True)
class ExtractionTriggerReceipt:
    """Receipt returned after an MDM simulator triggers an HES extraction job."""

    job_id: str
    meter_count: int


class ExtractionTriggerPort(Protocol):
    """Outbound port for MDM simulators requesting scheduled multi-HES AMI extractions."""

    async def trigger_extraction(
        self,
        *,
        meter_serials: tuple[str, ...],
        start_utc: datetime,
        end_utc: datetime,
        correlation_id: str,
    ) -> Result[ExtractionTriggerReceipt, DomainError]: ...


class UtilitySimulatorComponentPort(Protocol):
    """Uniform lifecycle & control-plane contract implemented by every utility app simulator."""

    @property
    def component_id(self) -> str: ...

    @property
    def kind(self) -> UtilityComponentKind: ...

    @property
    def mount_path(self) -> str: ...

    def get_status(self) -> ComponentStatusSnapshot: ...

    def configure(
        self,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]: ...

    async def emit_tick(
        self,
        *,
        now_utc: datetime,
    ) -> Result[ComponentTickResult, DomainError]: ...

    def reset(self) -> None: ...
