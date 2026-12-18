"""Typed in-memory platform port fakes (delivery, storage, repos, secrets, pubsub, SFTP)."""

from __future__ import annotations

import hashlib
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime

from connections.domain import ConnectionEntityConfig, ConnectionSpec
from delivery_ledger.domain import (
    DeliveryExecutionRequest,
    DeliveryReceipt,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from entity_map.domain import GlobalEntityMapEntry
from seedwork import DomainError, JsonDict, NotFoundError, Result
from sftp.ports import SftpTransferError
from storage.ports import ClaimCheckEnvelope, ClaimCheckMode

from ._http_fakes import FIXED_NOW


class RecordingDeliveryExecutor:
    def __init__(self) -> None:
        self.requests: list[DeliveryExecutionRequest] = []

    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        self.requests.append(request)
        outcome_res = await send_fn()
        if outcome_res.is_err:
            return Result.fail(outcome_res.unwrap_err().error)
        outcome = outcome_res.unwrap()
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id=f"ig_dlv_{len(self.requests)}",
                idempotency_key=request.idempotency_key,
                target_system=request.target_system,
                transport=request.transport,
                external_ack_id=outcome.external_ack_id,
                http_status_code=outcome.http_status_code,
                was_idempotent_replay=False,
                delivered_at_utc=FIXED_NOW,
                response_payload_json=outcome.response_payload_json,
            )
        )


class StubClaimCheckRouter:
    def __init__(self, *, threshold_bytes: int = 16) -> None:
        self._threshold = threshold_bytes
        self.uploaded_keys: list[str] = []
        self._blobs: dict[str, bytes] = {}

    @property
    def threshold_bytes(self) -> int:
        return self._threshold

    async def route(
        self,
        *,
        stream_name: str,
        payload_bytes: bytes,
        extension: str = "json",
        content_type: str = "application/json",
        batch_id: str | None = None,
        metadata: JsonDict | None = None,
        partition_date_utc: datetime | None = None,
    ) -> Result[ClaimCheckEnvelope, DomainError]:
        _ = (metadata, partition_date_utc)
        digest = hashlib.sha256(payload_bytes).hexdigest()
        if len(payload_bytes) > self._threshold:
            key = f"{stream_name}/{batch_id or 'batch'}.{extension}"
            uri = f"s3://integrena-data/{key}"
            self.uploaded_keys.append(key)
            self._blobs[uri] = payload_bytes
            return Result.ok(
                ClaimCheckEnvelope(
                    mode=ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK,
                    payload_sha256=digest,
                    payload_bytes_length=len(payload_bytes),
                    claim_check_uri=uri,
                    content_type=content_type,
                )
            )
        return Result.ok(
            ClaimCheckEnvelope(
                mode=ClaimCheckMode.INLINE,
                payload_sha256=digest,
                payload_bytes_length=len(payload_bytes),
                inline_bytes=payload_bytes,
                content_type=content_type,
            )
        )

    async def resolve_payload(self, envelope: ClaimCheckEnvelope) -> Result[bytes, DomainError]:
        if envelope.inline_bytes is not None:
            return Result.ok(envelope.inline_bytes)
        if envelope.claim_check_uri is not None and envelope.claim_check_uri in self._blobs:
            return Result.ok(self._blobs[envelope.claim_check_uri])
        return Result.fail(NotFoundError(code="BLOB_NOT_FOUND", message="missing"))


class InMemoryConnectionRepo:
    def __init__(self, connections: Sequence[ConnectionSpec] = ()) -> None:
        self._by_id = {c.id: c for c in connections}

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return tuple(self._by_id.values())

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._by_id.get(connection_id)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return next((c for c in self._by_id.values() if c.slug == slug), None)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        self._by_id[spec.id] = spec
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        return Result.ok(self._by_id.pop(connection_id, None) is not None)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        _ = connection_id
        return ()

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return ()

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        _ = entity_id
        return None

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        _ = (entity_id, checkpoint_cursor, records_synced_delta, synced_at_utc)
        return Result.fail(NotFoundError(code="NOT_FOUND", message="missing"))

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        _ = entity_id
        return Result.ok(False)


class InMemoryGemRepo:
    def __init__(self) -> None:
        self.entries: dict[tuple[str, str, str], GlobalEntityMapEntry] = {}

    async def resolve_canonical_id(
        self,
        *,
        entity_type: str,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None:
        for entry in self.entries.values():
            if (
                entry.entity_type == entity_type
                and entry.external_system == external_system
                and entry.external_id == external_id
            ):
                return entry
        return None

    async def resolve_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
    ) -> GlobalEntityMapEntry | None:
        return self.entries.get((entity_type, canonical_id, external_system))

    async def list_for_canonical(
        self,
        *,
        entity_type: str,
        canonical_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        return tuple(
            e
            for e in self.entries.values()
            if e.entity_type == entity_type and e.canonical_id == canonical_id
        )

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        key = (entry.entity_type, entry.canonical_id, entry.external_system)
        self.entries[key] = entry
        return Result.ok(entry)

    async def reassign_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        entry_res = GlobalEntityMapEntry.create(
            entity_type=entity_type,
            canonical_id=canonical_id,
            external_system=external_system,
            external_id=new_external_id,
            now_utc=updated_at_utc,
        )
        if entry_res.is_err:
            return Result.fail(entry_res.unwrap_err())
        return await self.upsert(entry_res.unwrap())


class StubSecretProvider:
    def __init__(self, secrets: Mapping[str, str]) -> None:
        self._secrets = dict(secrets)

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        val = self._secrets.get(secret_ref)
        if val is None:
            return Result.fail(NotFoundError(code="SECRET_NOT_FOUND", message=secret_ref))
        return Result.ok(val)


class RecordingMessagePublisher:
    def __init__(self) -> None:
        self.published: list[tuple[str, str, bytes, Mapping[str, str] | None]] = []

    async def publish_json(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_type: str = "platform.command",
        connection: ConnectionSpec | None = None,
    ) -> Result[str, DomainError]:
        _ = (correlation_id, event_type, connection)
        self.published.append((topic, key, payload_bytes, headers))
        return Result.ok(f"msg-{len(self.published)}")


class InMemorySftpTransfer:
    def __init__(self, *, fail_on_rename: bool = False) -> None:
        self.files: dict[str, bytes] = {}
        self.removed: list[str] = []
        self._fail_on_rename = fail_on_rename

    async def write_bytes(self, remote_path: str, payload: bytes) -> None:
        self.files[remote_path] = payload

    async def rename(self, source_path: str, target_path: str) -> None:
        if self._fail_on_rename:
            raise SftpTransferError("simulated rename error")
        self.files[target_path] = self.files.pop(source_path)

    async def remove(self, remote_path: str) -> None:
        self.removed.append(remote_path)
        self.files.pop(remote_path, None)
