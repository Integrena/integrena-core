"""Application use case for Stage 3 audited outbound Delivery Ledger replay."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime

import structlog

from api.ports import OpsPage, PlatformOpsStorePort
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
)
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
)
from http_api import DeliveryWorkflowIdResolverPort
from replay import (
    REPLAY_ID_PREFIX,
    ExecuteReplayCommandDTO,
    ReplayCoordinatorPort,
    ReplayStage,
    ReplayStatus,
    ReplayTargetType,
)
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    generate_id,
)

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class ListDeliveriesQuery:
    """Co-located CQRS query DTO for paginated Outbound Delivery Ledger listing."""

    target_system: str | None = None
    status: DeliveryStatus | None = None
    correlation_id: str | None = None
    external_ack_id: str | None = None
    from_utc: datetime | None = None
    to_utc: datetime | None = None
    limit: int = 50
    offset: int = 0


class ListDeliveriesUseCase:
    """Lists paginated Outbound Delivery Ledger entries through PlatformOpsStorePort."""

    def __init__(self, *, ops_store: PlatformOpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(
        self, query: ListDeliveriesQuery
    ) -> Result[OpsPage[DeliveryLedgerEntry], DomainError]:
        if (
            query.from_utc is not None
            and query.to_utc is not None
            and query.from_utc.astimezone(UTC) > query.to_utc.astimezone(UTC)
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_TIME_RANGE",
                    message="from_utc must be less than or equal to to_utc.",
                    remediation_hint="Provide a valid chronological [from_utc, to_utc] window.",
                )
            )
        page = await self._ops_store.list_deliveries(
            target_system=query.target_system,
            status=query.status,
            correlation_id=query.correlation_id,
            external_ack_id=query.external_ack_id,
            from_utc=query.from_utc,
            to_utc=query.to_utc,
            limit=query.limit,
            offset=query.offset,
        )
        return Result.ok(page)


@dataclass(frozen=True)
class GetDeliveryDetailQuery:
    """Co-located CQRS query DTO for fetching one full Delivery Ledger entry with payloads."""

    delivery_id: str


@dataclass(frozen=True)
class DeliveryDetailDto:
    """Co-located response DTO combining a DeliveryLedgerEntry with its correlated workflow ID."""

    entry: DeliveryLedgerEntry
    workflow_id: str | None = None


class GetDeliveryDetailUseCase:
    """Fetch a single DeliveryLedgerEntry including request and response JSON payloads."""

    def __init__(
        self,
        *,
        ops_store: PlatformOpsStorePort,
        delivery_workflow_id_resolver: DeliveryWorkflowIdResolverPort | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._workflow_id_resolver = delivery_workflow_id_resolver

    async def execute(
        self, query: GetDeliveryDetailQuery
    ) -> Result[DeliveryDetailDto, DomainError]:
        clean_id = query.delivery_id.strip()
        if not clean_id:
            return Result.fail(
                ValidationError(
                    code="VALIDATION_ERROR",
                    message="delivery_id must be non-empty.",
                    remediation_hint="Provide a valid delivery_ledger ID.",
                )
            )
        entry = await self._ops_store.get_delivery_by_id(clean_id)
        if entry is None:
            return Result.fail(
                NotFoundError(
                    code="DELIVERY_LEDGER_NOT_FOUND",
                    message=f"Delivery ledger entry '{clean_id}' was not found.",
                    remediation_hint="Verify delivery_id from GET /api/v1/deliveries.",
                )
            )
        resolved_wf_id = (
            self._workflow_id_resolver.derive_workflow_id(entry)
            if self._workflow_id_resolver is not None
            else None
        )
        return Result.ok(
            DeliveryDetailDto(
                entry=entry,
                workflow_id=resolved_wf_id,
            )
        )


@dataclass(frozen=True)
class ReplayDeliveryCommand:
    """Co-located command to re-drive a failed outbound delivery."""

    delivery_id: str
    actor_subject: str
    reason: str
    idempotency_key: str | None = None
    audit_metadata: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ReplayDeliveryResultDto:
    """Outcome of triggering an audited Stage 3 delivery replay."""

    delivery_id: str
    replay_id: str
    new_trace_id: str
    audit_log_id: str
    was_idempotency_hit: bool = False


class ReplayDeliveryUseCase:
    """Re-drives a failed delivery via Stage 3 ReplayCoordinator with fail-closed audit intent first."""

    def __init__(
        self,
        *,
        ops_store: PlatformOpsStorePort,
        replay_coordinator: ReplayCoordinatorPort | None,
    ) -> None:
        self._ops_store = ops_store
        self._replay_coordinator = replay_coordinator

    async def execute(
        self, cmd: ReplayDeliveryCommand
    ) -> Result[ReplayDeliveryResultDto, DomainError]:
        if not cmd.reason.strip():
            return Result.fail(
                ValidationError(
                    code="VALIDATION_ERROR",
                    message="A non-empty audit reason is required to replay an outbound delivery.",
                    remediation_hint="Provide an incident ticket or explanation in 'reason'.",
                )
            )
        if self._replay_coordinator is None:
            return Result.fail(
                TransientError(
                    code="REPLAY_UNAVAILABLE",
                    message="Replay coordinator is not configured on ApiRuntime.",
                    remediation_hint="Wire UniversalReplayCoordinator on ApiRuntime at startup.",
                )
            )
        entry = await self._ops_store.get_delivery_by_id(cmd.delivery_id)
        if entry is None:
            return Result.fail(
                NotFoundError(
                    code="DELIVERY_LEDGER_NOT_FOUND",
                    message=f"Delivery ledger entry '{cmd.delivery_id}' was not found.",
                    remediation_hint="Verify delivery_id from GET /api/v1/deliveries.",
                )
            )
        if entry.status in (DeliveryStatus.DELIVERED, DeliveryStatus.IN_FLIGHT):
            return Result.fail(
                ConflictError(
                    code="DELIVERY_NOT_REPLAYABLE",
                    message=(
                        f"Delivery '{entry.id}' is currently {entry.status.value} and cannot be "
                        "replayed to prevent duplicate downstream billing."
                    ),
                    remediation_hint="Only FAILED or RETRYING delivery ledger rows can be replayed.",
                )
            )

        idem_key = (
            cmd.idempotency_key.strip()
            if cmd.idempotency_key and cmd.idempotency_key.strip()
            else f"replay:delivery:{entry.id}:{generate_id(REPLAY_ID_PREFIX)}"
        )

        # Persist immutable NERC CIP audit intent BEFORE triggering downstream replay side effect.
        meta = dict(cmd.audit_metadata)
        meta["target_system"] = entry.target_system
        meta["idempotency_key"] = idem_key
        audit_entry = OperatorAuditEntry.create(
            actor_subject=cmd.actor_subject,
            action=PlatformAuditAction.DELIVERY_REPLAY.value,
            resource_type="delivery_ledger",
            resource_id=entry.id,
            reason=cmd.reason.strip(),
            metadata=meta,
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            logger.error(
                "delivery_replay_audit_persist_failed",
                delivery_id=entry.id,
                actor_subject=cmd.actor_subject,
            )
            return Result.fail(audit_res.unwrap_err())

        replay_res = await self._replay_coordinator.execute(
            ExecuteReplayCommandDTO(
                target_id=entry.id,
                target_stage=ReplayStage.STAGE_3_SILVER_EGRESS,
                target_type=ReplayTargetType.RECORD,
                actor=cmd.actor_subject,
                reason=cmd.reason.strip(),
                idempotency_key=idem_key,
                original_trace_id=entry.correlation_id or entry.id,
                correlation_id=entry.correlation_id,
            )
        )
        if replay_res.is_err:
            err = replay_res.unwrap_err()
            logger.error(
                "delivery_replay_failed",
                delivery_id=entry.id,
                audit_log_id=audit_entry.id,
                actor_subject=cmd.actor_subject,
                error_code=err.code,
            )
            return Result.fail(err)
        replay_out = replay_res.unwrap()

        if replay_out.was_idempotency_hit and replay_out.status is ReplayStatus.FAILED:
            return Result.fail(
                ConflictError(
                    code="REPLAY_PREVIOUSLY_FAILED",
                    message=(
                        f"Prior replay '{replay_out.replay_id}' for idempotency key '{idem_key}' "
                        "ended in FAILED status."
                    ),
                    remediation_hint="Submit a new idempotency key to trigger a fresh replay attempt.",
                )
            )

        logger.info(
            "delivery_replay_triggered",
            delivery_id=entry.id,
            replay_id=replay_out.replay_id,
            audit_log_id=audit_entry.id,
            was_idempotency_hit=replay_out.was_idempotency_hit,
            actor_subject=cmd.actor_subject,
        )
        return Result.ok(
            ReplayDeliveryResultDto(
                delivery_id=entry.id,
                replay_id=replay_out.replay_id,
                new_trace_id=replay_out.trace_id,
                audit_log_id=audit_entry.id,
                was_idempotency_hit=replay_out.was_idempotency_hit,
            )
        )
