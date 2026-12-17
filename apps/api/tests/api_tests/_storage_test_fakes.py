"""In-memory ObjectStoragePort fake for apps/api Layer-1 unit tests."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime

from seedwork import DomainError, NotFoundError, Result
from storage import CompressionCodec, StorageLayer


class FakeObjectStorage:
    """In-memory ObjectStoragePort implementation for platform API unit tests."""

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
        res = await self.get_bytes(uri)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        return Result.ok(res.unwrap()[offset : offset + length])

    async def stream_bytes(self, uri: str) -> AsyncIterator[bytes]:
        if uri not in self.blobs:
            raise FileNotFoundError(uri)
        yield self.blobs[uri]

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
