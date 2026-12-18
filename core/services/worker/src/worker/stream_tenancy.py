"""Broker-agnostic tenant header partitioning and disposition merging for TemporalStreamBridge."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence

import structlog

from config import RuntimeSettings
from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from runtime import StreamTriggerSpec, load_tenancy_manifest
from runtime.worker import (
    WorkerTenancyBundle,
    WorkerTenancyContext,
    resolve_worker_tenancy_bundle,
)
from secret_store import MountedSecretsProvider
from storage.adapters import ObstoreObjectStorage
from temporal import WorkflowTenantScopePort

logger = structlog.get_logger(__name__)

TENANT_HEADER_NAME = "x-integrena-tenant-id"
_TENANT_ID_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")


def extract_valid_tenant_id(headers: Mapping[str, str]) -> str | None:
    """Case-insensitive lookup and strict regex validation of the tenant routing header."""
    raw_value: str | None = None
    for key, value in headers.items():
        if key.strip().lower() == TENANT_HEADER_NAME:
            raw_value = value
            break
    if raw_value is None:
        return None
    cleaned = raw_value.strip()
    if not cleaned or _TENANT_ID_RE.fullmatch(cleaned) is None:
        return None
    return cleaned


def partition_messages_by_tenant(
    trigger: StreamTriggerSpec,
    messages: Sequence[ReceivedMessage],
) -> tuple[dict[str, list[ReceivedMessage]], dict[str, ConsumerVerdict]]:
    """Group micro-batch messages by validated tenant header, rejecting missing/malformed frames."""
    groups: dict[str, list[ReceivedMessage]] = {}
    rejected: dict[str, ConsumerVerdict] = {}
    for msg in messages:
        tenant_id = extract_valid_tenant_id(msg.headers)
        if tenant_id is None:
            logger.error(
                "stream_bridge_invalid_tenant_header_rejected",
                trigger_name=trigger.trigger_name,
                topic=msg.topic,
                ack_token=msg.ack_token,
                partition=msg.partition,
                offset=msg.offset,
            )
            rejected[msg.ack_token] = ConsumerVerdict.REJECT
            continue
        groups.setdefault(tenant_id, []).append(msg)
    return groups, rejected


def merge_batch_dispositions(
    messages: Sequence[ReceivedMessage],
    initial_verdicts: Mapping[str, ConsumerVerdict],
    group_results: Sequence[tuple[Sequence[ReceivedMessage], BatchDisposition]],
) -> BatchDisposition:
    """Combine per-tenant group BatchDispositions and early header rejections per ack_token."""
    if not messages:
        return BatchDisposition.ack_all()

    merged: dict[str, ConsumerVerdict] = dict(initial_verdicts)
    for group_msgs, disp in group_results:
        for msg in group_msgs:
            merged[msg.ack_token] = disp.verdict_for(msg)

    unique_verdicts = set(merged.values())
    if len(unique_verdicts) == 1 and len(merged) == len(messages):
        sole = next(iter(unique_verdicts))
        if sole is ConsumerVerdict.ACK:
            return BatchDisposition.ack_all()
        if sole is ConsumerVerdict.NACK:
            return BatchDisposition.nack_all()
        if sole is ConsumerVerdict.REJECT:
            return BatchDisposition.reject_all()

    return BatchDisposition.with_overrides(
        default_verdict=ConsumerVerdict.NACK,
        overrides=merged,
    )


def resolve_scoped_workflow_id(
    raw_workflow_id: str,
    *,
    workflow_scope: WorkflowTenantScopePort | None,
    trigger_name: str,
) -> str | None:
    """Format workflow_id via active tenant scope or log and return None on validation/authz failure."""
    if workflow_scope is None:
        return raw_workflow_id
    scoped_res = workflow_scope.format_workflow_id(raw_workflow_id)
    if scoped_res.is_err:
        logger.error(
            "stream_bridge_workflow_scope_rejected",
            trigger_name=trigger_name,
            workflow_id=raw_workflow_id,
            error=scoped_res.unwrap_err().message,
        )
        return None
    return scoped_res.unwrap()


def build_standalone_stream_tenancy_bundle(settings: RuntimeSettings) -> WorkerTenancyBundle:
    """Load WorkerTenancyBundle for EXECUTE_SYNC stream workers running without WorkerDependencies."""
    base_storage = ObstoreObjectStorage.from_cell_config(
        scheme=settings.object_store_scheme.value,
        endpoint=settings.object_store_endpoint,
        bucket=settings.object_store_bucket,
        access_key=settings.object_store_access_key,
        secret_key=settings.object_store_secret_key,
        allow_http=settings.object_store_allow_http,
        region=settings.object_store_region,
    )
    base_secrets = (
        MountedSecretsProvider(settings.secrets_dir)
        if settings.secrets_dir is not None and settings.secrets_dir.is_dir()
        else None
    )
    return resolve_worker_tenancy_bundle(
        load_tenancy_manifest(),
        WorkerTenancyContext(
            settings=settings,
            base_object_storage=base_storage,
            base_secret_provider=base_secrets,
        ),
    )


__all__ = [
    "TENANT_HEADER_NAME",
    "build_standalone_stream_tenancy_bundle",
    "extract_valid_tenant_id",
    "merge_batch_dispositions",
    "partition_messages_by_tenant",
    "resolve_scoped_workflow_id",
]
