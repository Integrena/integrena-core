"""Async-first POSIX filesystem object storage adapter with CWE-22 containment & Result errors."""

from __future__ import annotations

import asyncio
import contextlib
import io
import os
from collections.abc import AsyncIterator
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote, urlparse

import structlog

from security import scrub_string_value
from seedwork import DomainError, Result, TransientError, ValidationError
from storage.codecs import StorageCodec
from storage.ports import (
    CompressionCodec,
    ObjectNotFoundError,
    StorageLayer,
    build_partitioned_key,
)

logger = structlog.get_logger(__name__)

_FILE_URI_PREFIX = "file://"
_STREAM_CHUNK_BYTES = 256 * 1024


class FileSystemObjectStorage:
    """Single-tenant POSIX / NFS adapter implementing async ObjectStoragePort with CWE-22 guards."""

    def __init__(self, base_directory: str | Path) -> None:
        self._base_directory = Path(base_directory).resolve()
        self._base_directory.mkdir(parents=True, exist_ok=True)

    @property
    def base_directory(self) -> Path:
        return self._base_directory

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
        return build_partitioned_key(
            layer=layer,
            stream_name=stream_name,
            batch_id=batch_id,
            extension=extension,
            compression=compression,
            partition_date_utc=partition_date_utc,
        )

    def _traversal_error(self, message: str, uri_or_key: str) -> Result[Path, DomainError]:
        safe_uri = scrub_string_value(uri_or_key)
        logger.error(
            "filesystem_storage_path_traversal_blocked",
            uri=safe_uri,
            base_directory=str(self._base_directory),
        )
        return Result.fail(
            ValidationError(
                code="PATH_TRAVERSAL_BLOCKED",
                message=scrub_string_value(message),
                remediation_hint="Keep all object keys strictly inside the configured storage root.",
            )
        )

    def _resolve_contained_path(self, uri_or_key: str) -> Result[Path, DomainError]:
        cleaned = uri_or_key.strip()
        if "\x00" in cleaned or "\\" in cleaned:
            return self._traversal_error(
                "Storage URI contains forbidden characters.",
                uri_or_key,
            )

        if cleaned.startswith(_FILE_URI_PREFIX):
            parsed = urlparse(cleaned)
            if parsed.netloc not in ("", "localhost"):
                return self._traversal_error(
                    f"Non-local file URI host rejected: '{uri_or_key}'.",
                    uri_or_key,
                )
            if parsed.query or parsed.fragment:
                return self._traversal_error(
                    f"Query or fragment components are forbidden in file URI: '{uri_or_key}'.",
                    uri_or_key,
                )
            unquoted_path = unquote(parsed.path)
            if "\x00" in unquoted_path or "\\" in unquoted_path:
                return self._traversal_error(
                    "Decoded file URI contains forbidden characters.",
                    uri_or_key,
                )
            candidate = Path(unquoted_path).resolve()
        elif "://" in cleaned:
            return self._traversal_error(
                f"Unsupported URI scheme for FileSystemObjectStorage: '{uri_or_key}'.",
                uri_or_key,
            )
        elif cleaned.startswith("/"):
            return self._traversal_error(
                f"Absolute filesystem path rejected as relative key: '{uri_or_key}'.",
                uri_or_key,
            )
        else:
            raw_segments = [seg for seg in cleaned.split("/") if seg]
            if any(seg in (".", "..") for seg in raw_segments):
                return self._traversal_error(
                    f"Relative path traversal segment blocked in '{uri_or_key}'.",
                    uri_or_key,
                )
            candidate = (self._base_directory / cleaned).resolve()

        if not candidate.is_relative_to(self._base_directory):
            return self._traversal_error(
                f"Storage URI escapes base directory: '{uri_or_key}'.",
                uri_or_key,
            )
        return Result.ok(candidate)

    def _resolve_object_path(self, uri_or_key: str) -> Result[Path, DomainError]:
        path_res = self._resolve_contained_path(uri_or_key)
        if path_res.is_err:
            return path_res
        candidate = path_res.unwrap()
        if candidate == self._base_directory:
            return self._traversal_error(
                "Object URI cannot target the root storage directory itself.",
                uri_or_key,
            )
        return Result.ok(candidate)

    def _resolve_prefix_path(self, prefix: str) -> Result[Path, DomainError]:
        return self._resolve_contained_path(prefix)

    async def put_bytes(
        self,
        uri: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> Result[str, DomainError]:
        _ = content_type
        path_res = self._resolve_object_path(uri)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        target = path_res.unwrap()
        try:
            await asyncio.to_thread(self._atomic_write, target, data)
        except OSError as exc:
            safe_error = scrub_string_value(str(exc))
            logger.error("filesystem_put_failed", path=str(target), error=safe_error)
            return Result.fail(
                TransientError(
                    code="STORAGE_IO_ERROR",
                    message=f"Failed to write '{scrub_string_value(uri)}': {safe_error}",
                    remediation_hint="Check filesystem permissions and available disk space.",
                )
            )
        return Result.ok(f"{_FILE_URI_PREFIX}{target}")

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
        key_res = self.build_partitioned_key(
            layer=layer,
            stream_name=stream_name,
            batch_id=batch_id,
            extension=extension,
            compression=compression,
            partition_date_utc=partition_date_utc,
        )
        if key_res.is_err:
            return key_res
        encoded_res = await asyncio.to_thread(StorageCodec.compress, data, compression)
        if encoded_res.is_err:
            return Result.fail(encoded_res.unwrap_err())
        return await self.put_bytes(
            key_res.unwrap(),
            encoded_res.unwrap(),
            content_type=content_type,
        )

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        safe_uri = scrub_string_value(uri)
        path_res = self._resolve_object_path(uri)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        target = path_res.unwrap()
        try:
            is_file = await asyncio.to_thread(target.is_file)
            if not is_file:
                return Result.fail(
                    ObjectNotFoundError(
                        object_uri=safe_uri,
                        message=f"Object not found: '{safe_uri}'.",
                        remediation_hint="Verify the URI exists in object storage.",
                    )
                )
            return Result.ok(await asyncio.to_thread(target.read_bytes))
        except FileNotFoundError:
            return Result.fail(
                ObjectNotFoundError(
                    object_uri=safe_uri,
                    message=f"Object not found: '{safe_uri}'.",
                    remediation_hint="Verify the URI exists in object storage.",
                )
            )
        except OSError as exc:
            safe_error = scrub_string_value(str(exc))
            logger.error("filesystem_get_failed", path=str(target), error=safe_error)
            return Result.fail(
                TransientError(
                    code="STORAGE_IO_ERROR",
                    message=f"Failed to read '{safe_uri}': {safe_error}",
                    remediation_hint="Check filesystem permissions and mount health.",
                )
            )

    async def get_byte_range(
        self,
        uri: str,
        *,
        offset: int,
        length: int,
    ) -> Result[bytes, DomainError]:
        safe_uri = scrub_string_value(uri)
        if offset < 0 or length < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_BYTE_RANGE",
                    message=f"Invalid byte range offset={offset}, length={length}.",
                    remediation_hint="Byte offset and length must be non-negative integers.",
                )
            )
        path_res = self._resolve_object_path(uri)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        target = path_res.unwrap()
        try:
            is_file = await asyncio.to_thread(target.is_file)
            if not is_file:
                return Result.fail(
                    ObjectNotFoundError(
                        object_uri=safe_uri,
                        message=f"Object not found: '{safe_uri}'.",
                        remediation_hint="Verify the URI exists in object storage.",
                    )
                )
            if length == 0:
                return Result.ok(b"")
            return Result.ok(await asyncio.to_thread(self._read_range_sync, target, offset, length))
        except FileNotFoundError:
            return Result.fail(
                ObjectNotFoundError(
                    object_uri=safe_uri,
                    message=f"Object not found: '{safe_uri}'.",
                    remediation_hint="Verify the URI exists in object storage.",
                )
            )
        except OSError as exc:
            safe_error = scrub_string_value(str(exc))
            logger.error("filesystem_get_range_failed", path=str(target), error=safe_error)
            return Result.fail(
                TransientError(
                    code="STORAGE_IO_ERROR",
                    message=f"Failed to read byte range for '{safe_uri}': {safe_error}",
                    remediation_hint="Check filesystem permissions and mount health.",
                )
            )

    async def open_read_stream(
        self,
        uri: str,
    ) -> Result[AsyncIterator[bytes], DomainError]:
        safe_uri = scrub_string_value(uri)
        path_res = self._resolve_object_path(uri)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        target = path_res.unwrap()
        try:
            is_file = await asyncio.to_thread(target.is_file)
            if not is_file:
                return Result.fail(
                    ObjectNotFoundError(
                        object_uri=safe_uri,
                        message=f"Object not found: '{safe_uri}'.",
                        remediation_hint="Verify the URI exists in object storage.",
                    )
                )
            handle: io.BufferedReader = await asyncio.to_thread(target.open, "rb")
        except FileNotFoundError:
            return Result.fail(
                ObjectNotFoundError(
                    object_uri=safe_uri,
                    message=f"Object not found: '{safe_uri}'.",
                    remediation_hint="Verify the URI exists in object storage.",
                )
            )
        except OSError as exc:
            safe_error = scrub_string_value(str(exc))
            logger.error("filesystem_open_stream_failed", path=str(target), error=safe_error)
            return Result.fail(
                TransientError(
                    code="STORAGE_IO_ERROR",
                    message=f"Failed to open stream for '{safe_uri}': {safe_error}",
                    remediation_hint="Check filesystem permissions and mount health.",
                )
            )

        async def _stream() -> AsyncIterator[bytes]:
            try:
                while True:
                    chunk = await asyncio.to_thread(handle.read, _STREAM_CHUNK_BYTES)
                    if not chunk:
                        break
                    yield chunk
            finally:
                with contextlib.suppress(OSError):
                    await asyncio.to_thread(handle.close)

        return Result.ok(_stream())

    async def delete(self, uri: str) -> Result[bool, DomainError]:
        path_res = self._resolve_object_path(uri)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        target = path_res.unwrap()
        try:
            existed = await asyncio.to_thread(target.is_file)
            if existed:
                await asyncio.to_thread(target.unlink, missing_ok=True)
            return Result.ok(existed)
        except OSError as exc:
            safe_error = scrub_string_value(str(exc))
            logger.error("filesystem_delete_failed", path=str(target), error=safe_error)
            return Result.fail(
                TransientError(
                    code="STORAGE_IO_ERROR",
                    message=f"Failed to delete '{scrub_string_value(uri)}': {safe_error}",
                    remediation_hint="Check filesystem permissions.",
                )
            )

    async def exists(self, uri: str) -> Result[bool, DomainError]:
        path_res = self._resolve_object_path(uri)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        target = path_res.unwrap()
        try:
            return Result.ok(await asyncio.to_thread(target.is_file))
        except OSError as exc:
            safe_error = scrub_string_value(str(exc))
            logger.error("filesystem_exists_failed", path=str(target), error=safe_error)
            return Result.fail(
                TransientError(
                    code="STORAGE_IO_ERROR",
                    message=f"Failed to stat '{scrub_string_value(uri)}': {safe_error}",
                    remediation_hint="Check filesystem permissions.",
                )
            )

    async def iter_keys(
        self,
        prefix: str,
        *,
        limit: int = 10_000,
    ) -> Result[tuple[str, ...], DomainError]:
        if limit <= 0:
            return Result.ok(())
        path_res = self._resolve_prefix_path(prefix)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        search_root = path_res.unwrap()
        try:
            keys = await asyncio.to_thread(self._list_keys_sync, search_root, limit)
            return Result.ok(keys)
        except OSError as exc:
            safe_error = scrub_string_value(str(exc))
            safe_prefix = scrub_string_value(prefix)
            logger.error("filesystem_list_failed", prefix=safe_prefix, error=safe_error)
            return Result.fail(
                TransientError(
                    code="STORAGE_IO_ERROR",
                    message=f"Failed to list keys under '{safe_prefix}': {safe_error}",
                    remediation_hint="Check filesystem permissions.",
                )
            )

    def _list_keys_sync(self, search_root: Path, limit: int) -> tuple[str, ...]:
        if not search_root.exists():
            return ()
        keys: list[str] = []
        if search_root.is_file() and not search_root.is_symlink():
            keys.append(search_root.relative_to(self._base_directory).as_posix())
            return tuple(keys)
        for root_str, dirnames, filenames in os.walk(search_root, followlinks=False):
            dirnames.sort()
            filenames.sort()
            root_path = Path(root_str)
            for fname in filenames:
                if fname.startswith(".") and fname.endswith(".tmp"):
                    continue
                item = root_path / fname
                if item.is_symlink() or not item.is_file():
                    continue
                resolved = item.resolve()
                if not resolved.is_relative_to(self._base_directory):
                    continue
                keys.append(resolved.relative_to(self._base_directory).as_posix())
                if len(keys) >= limit:
                    return tuple(keys)
        return tuple(keys)

    @staticmethod
    def _read_range_sync(target: Path, offset: int, length: int) -> bytes:
        with target.open("rb") as handle:
            handle.seek(offset)
            return handle.read(length)

    @staticmethod
    def _atomic_write(target_path: Path, data: bytes) -> None:
        target_path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = target_path.with_name(
            f".{target_path.name}.{os.getpid()}.{os.urandom(6).hex()}.tmp"
        )
        written = False
        try:
            temp_path.write_bytes(data)
            os.replace(temp_path, target_path)
            written = True
        finally:
            if not written:
                with contextlib.suppress(OSError):
                    temp_path.unlink(missing_ok=True)
