"""Typed in-memory Layer-1 platform port fakes for Energy API plugin unit tests."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import replace
from datetime import datetime

from audit import OperatorAuditEntry, RawEventAudit
from connections import ConnectionEntityConfig, ConnectionRepositoryPort, ConnectionSpec
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from http_api import (
    OpsPage,
    PlatformOpsStorePort,
    WorkflowPipelineContext,
    extract_workflow_correlation_id,
)
from seedwork import DomainError, NotFoundError, Result
from storage import CompressionCodec, ObjectStoragePort, StorageLayer


class InMemoryPlatformOpsStore(PlatformOpsStorePort):
    """Typed in-memory Layer-1 PlatformOpsStorePort fake (deliveries + audit log)."""

    def __init__(
        self,
        *,
        deliveries: Sequence[DeliveryLedgerEntry] = (),
        raw_events: Sequence[RawEventAudit] = (),
        healthy_ping: bool = True,
    ) -> None:
        self.deliveries: dict[str, DeliveryLedgerEntry] = {d.id: d for d in deliveries}
        self.raw_events: dict[str, RawEventAudit] = {r.id: r for r in raw_events}
        self.audit_entries: list[OperatorAuditEntry] = []
        self.healthy_ping = healthy_ping

    async def ping(self) -> bool:
        return self.healthy_ping

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeliveryLedgerEntry]:
        items = list(self.deliveries.values())
        if target_system:
            items = [d for d in items if d.target_system.lower() == target_system.strip().lower()]
        if status is not None:
            st = status.value if isinstance(status, DeliveryStatus) else status.strip().upper()
            items = [d for d in items if d.status.value == st]
        if correlation_id:
            items = [d for d in items if d.correlation_id == correlation_id.strip()]
        if external_ack_id:
            items = [d for d in items if d.external_ack_id == external_ack_id.strip()]
        if from_utc is not None:
            items = [d for d in items if d.created_at_utc >= from_utc]
        if to_utc is not None:
            items = [d for d in items if d.created_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return self.deliveries.get(delivery_id)

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        self.audit_entries.insert(0, entry)
        return Result.ok(entry)

    async def list_audit_log(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[OperatorAuditEntry]:
        items = list(self.audit_entries)
        if actor_subject:
            items = [e for e in items if e.actor_subject == actor_subject.strip()]
        if action:
            items = [e for e in items if e.action == action.strip()]
        if resource_type:
            items = [e for e in items if e.resource_type == resource_type.strip()]
        if resource_id:
            items = [e for e in items if e.resource_id == resource_id.strip()]
        if from_utc is not None:
            items = [e for e in items if e.created_at_utc >= from_utc]
        if to_utc is not None:
            items = [e for e in items if e.created_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_platform_workflow_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        _ = workflow_type
        clean_wf = workflow_id.strip()
        if not clean_wf:
            return WorkflowPipelineContext()
        corr_id = extract_workflow_correlation_id(clean_wf)
        raw_event = next(
            (r for r in self.raw_events.values() if r.correlation_id in (corr_id, clean_wf)),
            None,
        )
        deliveries = tuple(
            d
            for d in self.deliveries.values()
            if d.correlation_id in (corr_id, clean_wf) or d.source_ref_id in (corr_id, clean_wf)
        )
        return WorkflowPipelineContext(
            correlation_id=corr_id,
            raw_event=raw_event,
            deliveries=deliveries,
            batch_records=(),
        )


class FakeObjectStorage(ObjectStoragePort):
    """Typed in-memory ObjectStoragePort fake for Bronze, Silver, and Quarantine blobs."""

    def __init__(self, blobs: dict[str, bytes] | None = None) -> None:
        self.blobs = dict(blobs or {})

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        data = self.blobs.get(uri)
        if data is None:
            return Result.fail(NotFoundError(code="NOT_FOUND", message=f"Missing {uri}"))
        return Result.ok(data)

    async def get_byte_range(
        self, uri: str, *, offset: int, length: int
    ) -> Result[bytes, DomainError]:
        data = self.blobs.get(uri)
        if data is None:
            return Result.fail(NotFoundError(code="NOT_FOUND", message=f"Missing {uri}"))
        return Result.ok(data[offset : offset + length])

    async def stream_bytes(self, uri: str) -> AsyncIterator[bytes]:
        data = self.blobs.get(uri)
        if data is None:
            raise FileNotFoundError(uri)
        yield data

    async def open_read_stream(self, uri: str) -> Result[AsyncIterator[bytes], DomainError]:
        res = await self.get_bytes(uri)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        payload = res.unwrap()

        async def _gen() -> AsyncIterator[bytes]:
            yield payload

        return Result.ok(_gen())

    async def put_bytes(
        self, uri: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> Result[str, DomainError]:
        _ = content_type
        self.blobs[uri] = data
        return Result.ok(uri)

    async def put_partitioned(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        data: bytes,
        extension: str = "raw",
        compression: CompressionCodec = CompressionCodec.NONE,
        content_type: str = "application/octet-stream",
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        _ = (compression, content_type, partition_date_utc)
        uri = f"{layer.value}/{stream_name}/{batch_id}.{extension}"
        self.blobs[uri] = data
        return Result.ok(uri)

    async def delete(self, uri: str) -> Result[bool, DomainError]:
        return Result.ok(self.blobs.pop(uri, None) is not None)

    async def exists(self, uri: str) -> Result[bool, DomainError]:
        return Result.ok(uri in self.blobs)

    async def iter_keys(
        self, prefix: str, *, limit: int = 10_000
    ) -> Result[tuple[str, ...], DomainError]:
        return Result.ok(tuple(k for k in self.blobs if k.startswith(prefix))[:limit])

    def build_partitioned_key(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        extension: str = "raw",
        compression: CompressionCodec = CompressionCodec.NONE,
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        _ = (compression, partition_date_utc)
        return Result.ok(f"{layer.value}/{stream_name}/{batch_id}.{extension}")


class InMemoryConnectionRepo(ConnectionRepositoryPort):
    """Typed in-memory ConnectionRepositoryPort fake for connection entity record tests."""

    def __init__(self) -> None:
        self.connections: dict[str, ConnectionSpec] = {}
        self.entities: dict[str, ConnectionEntityConfig] = {}

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return tuple(self.connections.values())

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self.connections.get(connection_id)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return next((c for c in self.connections.values() if c.slug == slug), None)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        self.connections[spec.id] = spec
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        removed = self.connections.pop(connection_id, None) is not None
        for eid in [k for k, v in self.entities.items() if v.connection_id == connection_id]:
            self.entities.pop(eid, None)
        return Result.ok(removed)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        return tuple(e for e in self.entities.values() if e.connection_id == connection_id)

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return tuple(self.entities.values())

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return self.entities.get(entity_id)

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        self.entities[entity.id] = entity
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        existing = self.entities.get(entity_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"Entity '{entity_id}' not found",
                    remediation_hint="Save entity first",
                )
            )
        updated = replace(
            existing,
            checkpoint_cursor=checkpoint_cursor,
            total_records_synced=existing.total_records_synced + max(0, records_synced_delta),
            last_synced_at_utc=synced_at_utc,
            updated_at_utc=synced_at_utc,
        )
        self.entities[entity_id] = updated
        return Result.ok(updated)

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.entities.pop(entity_id, None) is not None)
