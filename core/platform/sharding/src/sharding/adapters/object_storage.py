"""Fail-closed TenantScopedObjectStorage enforcing strict ``tenants/{tenant_id}/`` prefix isolation."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime
from urllib.parse import unquote, urlparse

import structlog

from security import scrub_string_value
from seedwork import AuthorizationError, DomainError, Result, ValidationError
from sharding.domain.context import require_tenant_context
from storage.codecs import StorageCodec
from storage.ports import (
    CompressionCodec,
    ObjectStoragePort,
    StorageLayer,
    build_partitioned_key,
)

logger = structlog.get_logger(__name__)

_TENANTS_NAMESPACE = "tenants"


class TenantScopedObjectStorage(ObjectStoragePort):
    """Decorator enforcing per-tenant URI prefix jailing over any ObjectStoragePort."""

    def __init__(self, *, inner: ObjectStoragePort, base_uri: str = "") -> None:
        self._inner = inner
        self._base_uri = base_uri.rstrip("/")
        parsed = urlparse(self._base_uri) if self._base_uri else None
        self._scheme = parsed.scheme.lower() if parsed is not None else ""
        self._netloc = parsed.netloc.lower() if parsed is not None else ""
        self._base_path = parsed.path.rstrip("/") if parsed is not None else ""

    def _scope_segments(
        self,
        uri_or_key: str,
        *,
        tenant_id: str,
        allow_empty: bool = False,
    ) -> Result[tuple[str, list[str]], DomainError]:
        safe_uri = scrub_string_value(uri_or_key)
        raw = uri_or_key.strip()
        if "\x00" in raw or "\\" in raw:
            return Result.fail(
                ValidationError(
                    code="PATH_TRAVERSAL_BLOCKED",
                    message=f"Storage key contains forbidden characters: '{safe_uri}'.",
                    remediation_hint="Remove null bytes and backslashes from object keys.",
                )
            )

        prefix_url = ""
        key_part = raw
        if "://" in raw:
            parsed = urlparse(raw)
            if parsed.query or parsed.fragment:
                return Result.fail(
                    ValidationError(
                        code="PATH_TRAVERSAL_BLOCKED",
                        message=f"Query or fragment forbidden in storage URI: '{safe_uri}'.",
                        remediation_hint="Strip query parameters and fragments from URIs.",
                    )
                )
            if self._scheme and (
                parsed.scheme.lower() != self._scheme or parsed.netloc.lower() != self._netloc
            ):
                return Result.fail(
                    AuthorizationError(
                        code="CROSS_TENANT_STORAGE_ACCESS_DENIED",
                        message=f"URI '{safe_uri}' escapes configured bucket '{self._base_uri}'.",
                        remediation_hint="Use URIs within the active tenant storage bucket.",
                    )
                )
            prefix_url = f"{parsed.scheme.lower()}://{parsed.netloc}"
            decoded_path = unquote(parsed.path)
            if self._base_path:
                expected_base = f"{self._base_path}/"
                if decoded_path == self._base_path:
                    key_part = ""
                elif decoded_path.startswith(expected_base):
                    key_part = decoded_path.removeprefix(expected_base)
                    prefix_url = f"{prefix_url}{self._base_path}"
                else:
                    return Result.fail(
                        AuthorizationError(
                            code="CROSS_TENANT_STORAGE_ACCESS_DENIED",
                            message=f"URI '{safe_uri}' escapes base path '{self._base_path}'.",
                            remediation_hint="Keep all URIs within the configured storage prefix.",
                        )
                    )
            else:
                key_part = decoded_path.lstrip("/")
        else:
            if raw.startswith("/"):
                return Result.fail(
                    ValidationError(
                        code="PATH_TRAVERSAL_BLOCKED",
                        message=f"Leading slash rejected on relative storage key: '{safe_uri}'.",
                        remediation_hint="Provide a relative key without leading '/'.",
                    )
                )
            key_part = unquote(raw)

        if "\x00" in key_part or "\\" in key_part:
            return Result.fail(
                ValidationError(
                    code="PATH_TRAVERSAL_BLOCKED",
                    message=f"Decoded storage key contains forbidden characters: '{safe_uri}'.",
                    remediation_hint="Remove null bytes and backslashes from object keys.",
                )
            )
        segments = [seg for seg in key_part.split("/") if seg]
        if any(seg in (".", "..") for seg in segments):
            return Result.fail(
                ValidationError(
                    code="PATH_TRAVERSAL_BLOCKED",
                    message=f"Path traversal segment blocked in '{safe_uri}'.",
                    remediation_hint="Remove '.' and '..' path segments from storage keys.",
                )
            )
        if not segments and not allow_empty:
            return Result.fail(
                ValidationError(
                    code="PATH_TRAVERSAL_BLOCKED",
                    message=f"Empty object key rejected: '{safe_uri}'.",
                    remediation_hint="Provide a valid non-empty object key.",
                )
            )

        if segments and segments[0] == _TENANTS_NAMESPACE:
            if len(segments) < 2 or segments[1] != tenant_id:
                logger.error(
                    "cross_tenant_storage_access_blocked",
                    active_tenant_id=tenant_id,
                    uri=safe_uri,
                )
                return Result.fail(
                    AuthorizationError(
                        code="CROSS_TENANT_STORAGE_ACCESS_DENIED",
                        message=(
                            f"Access to storage URI '{safe_uri}' denied for tenant '{tenant_id}'."
                        ),
                        remediation_hint="Access only objects prefixed under your active tenant.",
                    )
                )
            scoped_segments = segments
        else:
            scoped_segments = [_TENANTS_NAMESPACE, tenant_id, *segments]

        return Result.ok((prefix_url, scoped_segments))

    def _scope_uri(
        self,
        uri_or_key: str,
        *,
        allow_empty: bool = False,
    ) -> Result[str, DomainError]:
        ctx_res = require_tenant_context()
        if ctx_res.is_err:
            return Result.fail(ctx_res.unwrap_err())
        tenant_id = ctx_res.unwrap().tenant_id
        seg_res = self._scope_segments(uri_or_key, tenant_id=tenant_id, allow_empty=allow_empty)
        if seg_res.is_err:
            return Result.fail(seg_res.unwrap_err())
        prefix_url, scoped_segments = seg_res.unwrap()
        joined = "/".join(scoped_segments)
        if prefix_url:
            return Result.ok(f"{prefix_url}/{joined}")
        return Result.ok(joined)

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
        ctx_res = require_tenant_context()
        if ctx_res.is_err:
            return Result.fail(ctx_res.unwrap_err())
        key_res = build_partitioned_key(
            layer=layer,
            stream_name=stream_name,
            batch_id=batch_id,
            extension=extension,
            compression=compression,
            partition_date_utc=partition_date_utc,
        )
        if key_res.is_err:
            return key_res
        return Result.ok(f"{_TENANTS_NAMESPACE}/{ctx_res.unwrap().tenant_id}/{key_res.unwrap()}")

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        scoped = self._scope_uri(uri)
        if scoped.is_err:
            return Result.fail(scoped.unwrap_err())
        return await self._inner.get_bytes(scoped.unwrap())

    async def get_byte_range(
        self, uri: str, *, offset: int, length: int
    ) -> Result[bytes, DomainError]:
        scoped = self._scope_uri(uri)
        if scoped.is_err:
            return Result.fail(scoped.unwrap_err())
        return await self._inner.get_byte_range(scoped.unwrap(), offset=offset, length=length)

    async def open_read_stream(self, uri: str) -> Result[AsyncIterator[bytes], DomainError]:
        scoped = self._scope_uri(uri)
        if scoped.is_err:
            return Result.fail(scoped.unwrap_err())
        return await self._inner.open_read_stream(scoped.unwrap())

    async def put_bytes(
        self, uri: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> Result[str, DomainError]:
        scoped = self._scope_uri(uri)
        if scoped.is_err:
            return Result.fail(scoped.unwrap_err())
        return await self._inner.put_bytes(scoped.unwrap(), data, content_type=content_type)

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
        return await self._inner.put_bytes(
            key_res.unwrap(),
            encoded_res.unwrap(),
            content_type=content_type,
        )

    async def delete(self, uri: str) -> Result[bool, DomainError]:
        scoped = self._scope_uri(uri)
        if scoped.is_err:
            return Result.fail(scoped.unwrap_err())
        return await self._inner.delete(scoped.unwrap())

    async def exists(self, uri: str) -> Result[bool, DomainError]:
        scoped = self._scope_uri(uri)
        if scoped.is_err:
            return Result.fail(scoped.unwrap_err())
        return await self._inner.exists(scoped.unwrap())

    async def iter_keys(
        self, prefix: str, *, limit: int = 10_000
    ) -> Result[tuple[str, ...], DomainError]:
        ctx_res = require_tenant_context()
        if ctx_res.is_err:
            return Result.fail(ctx_res.unwrap_err())
        tenant_id = ctx_res.unwrap().tenant_id
        scoped = self._scope_uri(prefix, allow_empty=True)
        if scoped.is_err:
            return Result.fail(scoped.unwrap_err())
        res = await self._inner.iter_keys(scoped.unwrap(), limit=limit)
        if res.is_err:
            return res
        expected_prefix = f"{_TENANTS_NAMESPACE}/{tenant_id}/"
        filtered = tuple(k for k in res.unwrap() if k.startswith(expected_prefix))
        return Result.ok(filtered)
