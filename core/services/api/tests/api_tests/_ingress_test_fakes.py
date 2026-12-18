"""Shared Layer-1 in-memory fakes for Unified Webhook Ingress and solution plugin tests."""

from __future__ import annotations

import hashlib
import hmac
from datetime import datetime

from api.ports import IngressTemporalDispatcherPort
from authz import CapabilityDescriptor, RoleDefinitionDTO
from connections import ConnectorCatalogItemDto, PipelineGraphSpec
from http_api import CommandCorrelationResolverPort, CommandSignalTarget
from policies import PolicyTypeDescriptor
from seedwork import DomainError, JsonDict, Result
from temporal.contracts import WorkflowCatalogEntryDto


class FakeIngressDispatcher(IngressTemporalDispatcherPort):
    """In-memory Temporal ingress dispatcher recording started & signaled workflows."""

    def __init__(self, *, signal_delivered: bool = True) -> None:
        self.started: list[tuple[str, str, JsonDict]] = []
        self.signaled: list[tuple[str, str, JsonDict]] = []
        self.signal_delivered = signal_delivered

    async def start_command_workflow(
        self,
        *,
        workflow_type: str,
        workflow_id: str,
        payload: JsonDict,
        task_queue: str | None = None,
    ) -> Result[str, DomainError]:
        _ = task_queue
        self.started.append((workflow_type, workflow_id, payload))
        return Result.ok(workflow_id)

    async def signal_command_workflow(
        self,
        *,
        workflow_id: str,
        signal_name: str,
        payload: JsonDict,
    ) -> Result[bool, DomainError]:
        self.signaled.append((workflow_id, signal_name, payload))
        return Result.ok(self.signal_delivered)


class InMemoryCommandCorrelationResolver(CommandCorrelationResolverPort):
    """Typed Layer-1 in-memory CommandCorrelationResolverPort stub scoped by connection ID."""

    def __init__(
        self,
        targets: dict[tuple[str | None, str], CommandSignalTarget] | None = None,
    ) -> None:
        self.targets: dict[tuple[str | None, str], CommandSignalTarget] = dict(targets or {})
        self.late_callbacks: list[tuple[str, str, str, JsonDict | None]] = []

    async def resolve_signal_targets(
        self,
        *,
        endpoint_slug: str,
        bound_connection_id: str | None,
        bound_vendor: str | None,
        signal_name: str,
        correlation_value: str,
    ) -> CommandSignalTarget:
        _ = (endpoint_slug, bound_vendor, signal_name)
        exact = self.targets.get((bound_connection_id, correlation_value))
        if exact is not None:
            return exact
        if bound_connection_id is None:
            return self.targets.get((None, correlation_value), CommandSignalTarget())
        return CommandSignalTarget()

    async def record_late_callback(
        self,
        *,
        matched_command_id: str,
        raw_event_id: str,
        correlation_id: str,
        received_at_utc: datetime,
        bronze_uri: str | None,
        parsed_payload: JsonDict | None,
    ) -> Result[bool, DomainError]:
        _ = (received_at_utc, bronze_uri)
        self.late_callbacks.append(
            (matched_command_id, raw_event_id, correlation_id, parsed_payload)
        )
        return Result.ok(True)


class StubLayer1SolutionPlugin:
    """Minimal Layer-1 ApiSolutionPlugin fake for testing plugin-contributed catalogs/allowlists."""

    def __init__(
        self,
        *,
        name: str = "sample_test_solution",
        allowed_categories: frozenset[str] = frozenset(),
        canonical_entities: frozenset[str] = frozenset(),
        non_pii_delivery_ref_types: frozenset[str] = frozenset(),
        webhook_workflows: frozenset[str] = frozenset(),
    ) -> None:
        self._name = name
        self._allowed_categories = allowed_categories
        self._canonical_entities = canonical_entities
        self._non_pii_delivery_ref_types = non_pii_delivery_ref_types
        self._webhook_workflows = webhook_workflows

    @property
    def name(self) -> str:
        return self._name

    def display_title(self) -> str | None:
        return None

    def connector_catalog(self) -> tuple[ConnectorCatalogItemDto, ...]:
        return ()

    def allowed_connection_categories(self) -> frozenset[str]:
        return self._allowed_categories

    def supported_canonical_entity_types(self) -> frozenset[str]:
        return self._canonical_entities

    def non_pii_delivery_source_ref_types(self) -> frozenset[str]:
        return self._non_pii_delivery_ref_types

    def workflow_catalog(self) -> tuple[WorkflowCatalogEntryDto, ...]:
        return ()

    def webhook_command_workflows(self) -> frozenset[str]:
        return self._webhook_workflows

    def pipeline_specs(self) -> tuple[PipelineGraphSpec, ...]:
        return ()

    def policy_type_descriptors(self) -> tuple[PolicyTypeDescriptor, ...]:
        return ()

    def capability_descriptors(self) -> tuple[CapabilityDescriptor, ...]:
        return ()

    def role_definitions(self) -> tuple[RoleDefinitionDTO, ...]:
        return ()

    def default_replay_workflow_name(self) -> str | None:
        return None

    def default_connection_sync_workflow_name(self) -> str | None:
        return None


def sign_hmac(secret: str, raw_body: bytes, ts: int) -> str:
    """Compute Integrena HMAC-SHA256 webhook signature header value."""
    msg = f"{ts}.".encode() + raw_body
    return "sha256=" + hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()
