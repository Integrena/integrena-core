"""Async-first cloud-agnostic object storage adapter built on Rust obstore (zero cloud SDKs)."""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import unquote, urlparse

import obstore
import obstore.exceptions as obstore_exc
import structlog
from obstore.store import LocalStore, MemoryStore, ObjectStore, from_url

from security import scrub_string_value
from seedwork import (
    AuthenticationError,
    AuthorizationError,
    DomainError,
    Result,
    TransientError,
    ValidationError,
)
from storage.codecs import StorageCodec
from storage.ports import (
    CompressionCodec,
    ObjectNotFoundError,
    StorageLayer,
    build_partitioned_key,
)

if TYPE_CHECKING:
    from obstore.store import (
        AzureConfig,
        ClientConfig,
        GCSConfig,
        RetryConfig,
        S3Config,
    )

logger = structlog.get_logger(__name__)

_AWS_S3_REGION_RE = re.compile(
    r"^s3(?:-fips)?(?:\.dualstack)?\.([a-z]{2}(?:-[a-z]+)+-\d)\.amazonaws\.com(?:\.cn)?$"
)


def extract_aws_s3_region(endpoint: str) -> str | None:
    """Extract AWS region from a standard regional S3 HTTPS endpoint for SigV4 signing."""
    hostname = (urlparse(endpoint).hostname or "").strip().lower()
    match = _AWS_S3_REGION_RE.match(hostname)
    return match.group(1) if match is not None else None


class ObstoreObjectStorage:
    """Zero-vendor-SDK async object storage adapter implementing ObjectStoragePort via obstore.

    Supports S3, MinIO, Azure ADLS Gen2, GCS, POSIX local, and in-memory stores via open wire
    protocols with native HTTP Byte-Range GET, streaming reads, and strict bucket/scheme isolation.
    """

    def __init__(self, store: ObjectStore, *, base_uri: str) -> None:
        self._store = store
        self._base_uri = base_uri.rstrip("/")
        parsed = urlparse(self._base_uri)
        self._scheme = parsed.scheme.lower()
        self._netloc = parsed.netloc.lower()
        self._base_path = parsed.path.rstrip("/")

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        config: S3Config | GCSConfig | AzureConfig | None = None,
        client_options: ClientConfig | None = None,
        retry_config: RetryConfig | None = None,
    ) -> ObstoreObjectStorage:
        """Instantiate an obstore adapter from a cloud, air-gapped MinIO, local, or memory URL."""
        clean_url = url.strip()
        parsed = urlparse(clean_url)
        scheme = parsed.scheme.lower()
        if scheme == "memory":
            bucket = parsed.netloc or "integrena"
            return cls(MemoryStore(), base_uri=f"memory://{bucket}")
        if scheme == "file":
            safe_url = scrub_string_value(url)
            if parsed.netloc not in ("", "localhost"):
                raise ValueError(f"Non-local file URI host rejected: '{safe_url}'")
            if parsed.query or parsed.fragment:
                raise ValueError(f"Query or fragment forbidden in file URI: '{safe_url}'")
            decoded_path = unquote(parsed.path)
            if not decoded_path or not decoded_path.startswith("/"):
                raise ValueError(f"file:// URI must specify an absolute path: '{safe_url}'")
            if "\x00" in decoded_path or "\\" in decoded_path:
                raise ValueError(f"Forbidden characters in file URI path: '{safe_url}'")
            local_path = Path(decoded_path).resolve()
            local_path.mkdir(parents=True, exist_ok=True)
            return cls(LocalStore(prefix=local_path), base_uri=f"file://{local_path}")
        if config is not None:
            store: ObjectStore = from_url(
                clean_url,
                config=config,
                client_options=client_options,
                retry_config=retry_config,
            )
        else:
            store = from_url(
                clean_url,
                client_options=client_options,
                retry_config=retry_config,
            )
        return cls(store, base_uri=clean_url)

    @classmethod
    def in_memory(cls, *, bucket: str = "integrena") -> ObstoreObjectStorage:
        """Create an in-memory obstore adapter backed by Rust MemoryStore."""
        return cls(MemoryStore(), base_uri=f"memory://{bucket}")

    @classmethod
    def from_cell_config(
        cls,
        *,
        scheme: str,
        endpoint: str,
        bucket: str,
        access_key: str = "",
        secret_key: str = "",
        allow_http: bool = False,
        region: str = "",
    ) -> ObstoreObjectStorage:
        """Build a cloud-agnostic store from explicit deployment cell parameters (S3/Azure/GCS/local)."""
        clean_endpoint = endpoint.strip()
        lower_endpoint = clean_endpoint.lower()
        if lower_endpoint.startswith(("memory://", "file://")):
            return cls.from_url(clean_endpoint)

        clean_bucket = bucket.strip()
        if not clean_bucket:
            raise ValueError("Object store bucket/container name must be non-empty.")

        clean_scheme = scheme.strip().lower() or "s3"
        client_options: ClientConfig = {"allow_http": allow_http}

        if clean_scheme == "azblob":
            azure_config: AzureConfig = {}
            if clean_endpoint:
                azure_config["endpoint"] = clean_endpoint
            hostname = (urlparse(clean_endpoint).hostname or "").strip().lower()
            account_name = ""
            for suffix in (
                ".blob.core.windows.net",
                ".dfs.core.windows.net",
                ".blob.fabric.microsoft.com",
                ".dfs.fabric.microsoft.com",
            ):
                if hostname.endswith(suffix):
                    account_name = hostname.removesuffix(suffix)
                    break
            resolved_account = account_name or access_key.strip()
            if resolved_account:
                azure_config["account_name"] = resolved_account
            if secret_key.strip():
                azure_config["account_key"] = secret_key.strip()
            return cls.from_url(
                f"az://{clean_bucket}",
                config=azure_config,
                client_options=client_options,
            )

        if clean_scheme == "gcs":
            gcs_config: GCSConfig = {}
            if clean_endpoint:
                gcs_config["base_url"] = clean_endpoint
            return cls.from_url(
                f"gs://{clean_bucket}",
                config=gcs_config,
                client_options=client_options,
            )

        if clean_scheme != "s3":
            raise ValueError(
                f"Unsupported object store scheme '{clean_scheme}'. Expected one of: s3, azblob, gcs."
            )

        s3_config: S3Config = {}
        if clean_endpoint:
            s3_config["endpoint"] = clean_endpoint
        resolved_region = region.strip() or (extract_aws_s3_region(clean_endpoint) or "")
        if resolved_region:
            s3_config["region"] = resolved_region
        if access_key.strip():
            s3_config["access_key_id"] = access_key.strip()
        if secret_key.strip():
            s3_config["secret_access_key"] = secret_key.strip()
        return cls.from_url(
            f"s3://{clean_bucket}",
            config=s3_config,
            client_options=client_options,
        )

    @property
    def base_uri(self) -> str:
        return self._base_uri

    @property
    def store(self) -> ObjectStore:
        return self._store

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

    def _extract_normalized_segments(self, uri_or_key: str) -> Result[list[str], DomainError]:
        safe_uri = scrub_string_value(uri_or_key)
        safe_base = scrub_string_value(self._base_uri)
        if "\x00" in uri_or_key or "\\" in uri_or_key:
            return Result.fail(
                ValidationError(
                    code="PATH_TRAVERSAL_BLOCKED",
                    message=f"Storage URI contains forbidden characters: '{safe_uri}'.",
                    remediation_hint="Remove null bytes and backslashes from object keys.",
                )
            )
        candidate = uri_or_key.strip()
        if "://" in candidate:
            parsed = urlparse(candidate)
            if parsed.query or parsed.fragment:
                return Result.fail(
                    ValidationError(
                        code="PATH_TRAVERSAL_BLOCKED",
                        message=f"Query or fragment components are forbidden in URI: '{safe_uri}'.",
                        remediation_hint="Strip query strings and fragments from storage URIs.",
                    )
                )
            if parsed.scheme.lower() != self._scheme or parsed.netloc.lower() != self._netloc:
                logger.error(
                    "obstore_cross_bucket_uri_blocked",
                    uri=safe_uri,
                    expected_base=safe_base,
                )
                return Result.fail(
                    ValidationError(
                        code="PATH_TRAVERSAL_BLOCKED",
                        message=(
                            f"URI '{safe_uri}' targets a different scheme/bucket than "
                            f"configured store '{safe_base}'."
                        ),
                        remediation_hint="Ensure object URIs belong to this deployment cell's configured bucket.",
                    )
                )
            cand_path = unquote(parsed.path)
            if self._base_path:
                expected_prefix = f"{self._base_path}/"
                if cand_path == self._base_path:
                    key = ""
                elif cand_path.startswith(expected_prefix):
                    key = cand_path.removeprefix(expected_prefix)
                else:
                    return Result.fail(
                        ValidationError(
                            code="PATH_TRAVERSAL_BLOCKED",
                            message=f"URI '{safe_uri}' escapes configured prefix '{self._base_path}'.",
                            remediation_hint="Keep all object URIs inside the configured store prefix.",
                        )
                    )
            else:
                key = cand_path.lstrip("/")
        elif candidate.startswith("/"):
            return Result.fail(
                ValidationError(
                    code="PATH_TRAVERSAL_BLOCKED",
                    message=f"Leading slash rejected on relative storage key: '{safe_uri}'.",
                    remediation_hint="Pass a relative key without leading '/' or a full bucket URI.",
                )
            )
        else:
            key = candidate

        if "\x00" in key or "\\" in key:
            return Result.fail(
                ValidationError(
                    code="PATH_TRAVERSAL_BLOCKED",
                    message=f"Decoded storage key contains forbidden characters: '{uri_or_key}'.",
                    remediation_hint="Remove null bytes and backslashes from object keys.",
                )
            )

        segments = [seg for seg in key.split("/") if seg]
        if any(seg in ("..", ".") for seg in segments):
            return Result.fail(
                ValidationError(
                    code="PATH_TRAVERSAL_BLOCKED",
                    message=f"Relative path traversal segment blocked in '{uri_or_key}'.",
                    remediation_hint="Use normalized relative keys without '.' or '..' segments.",
                )
            )
        return Result.ok(segments)

    def _extract_object_key(self, uri_or_key: str) -> Result[str, DomainError]:
        seg_res = self._extract_normalized_segments(uri_or_key)
        if seg_res.is_err:
            return Result.fail(seg_res.unwrap_err())
        segments = seg_res.unwrap()
        if not segments:
            return Result.fail(
                ValidationError(
                    code="PATH_TRAVERSAL_BLOCKED",
                    message=f"Empty object key is not permitted: '{uri_or_key}'.",
                    remediation_hint="Specify a valid non-empty object key.",
                )
            )
        return Result.ok("/".join(segments))

    def _extract_prefix_key(self, prefix: str) -> Result[str, DomainError]:
        seg_res = self._extract_normalized_segments(prefix)
        if seg_res.is_err:
            return Result.fail(seg_res.unwrap_err())
        return Result.ok("/".join(seg_res.unwrap()))

    def _to_uri(self, key: str) -> str:
        return f"{self._base_uri}/{key.lstrip('/')}"

    async def put_bytes(
        self,
        uri: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> Result[str, DomainError]:
        key_res = self._extract_object_key(uri)
        if key_res.is_err:
            return key_res
        key = key_res.unwrap()
        try:
            try:
                await obstore.put_async(
                    self._store,
                    key,
                    data,
                    attributes={"Content-Type": content_type},
                )
            except NotImplementedError:
                await obstore.put_async(self._store, key, data)
        except (obstore_exc.BaseError, OSError) as exc:
            return Result.fail(
                self._map_storage_error(
                    event_name="obstore_put_failed",
                    target=key,
                    exc=exc,
                    remediation_hint="Check object storage connectivity and permissions.",
                )
            )
        return Result.ok(self._to_uri(key))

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
        key_res = self._extract_object_key(uri)
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        key = key_res.unwrap()
        try:
            response = await obstore.get_async(self._store, key)
            return Result.ok(bytes(await response.bytes_async()))
        except (obstore_exc.NotFoundError, FileNotFoundError):
            return Result.fail(
                ObjectNotFoundError(
                    object_uri=uri,
                    message=f"Object not found: '{uri}'.",
                    remediation_hint="Verify the URI exists in object storage.",
                )
            )
        except (obstore_exc.BaseError, OSError) as exc:
            return Result.fail(
                self._map_storage_error(
                    event_name="obstore_get_failed",
                    target=key,
                    exc=exc,
                    remediation_hint="Check object storage connectivity and credentials.",
                )
            )

    async def get_byte_range(
        self,
        uri: str,
        *,
        offset: int,
        length: int,
    ) -> Result[bytes, DomainError]:
        if offset < 0 or length < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_BYTE_RANGE",
                    message=f"Invalid byte range offset={offset}, length={length}.",
                    remediation_hint="Byte offset and length must be non-negative integers.",
                )
            )
        key_res = self._extract_object_key(uri)
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        key = key_res.unwrap()
        if length == 0:
            exists_res = await self.exists(uri)
            if exists_res.is_err:
                return Result.fail(exists_res.unwrap_err())
            if not exists_res.unwrap():
                return Result.fail(
                    ObjectNotFoundError(
                        object_uri=uri,
                        message=f"Object not found: '{uri}'.",
                        remediation_hint="Verify the URI exists in object storage.",
                    )
                )
            return Result.ok(b"")
        try:
            result = await obstore.get_range_async(self._store, key, start=offset, length=length)
            return Result.ok(bytes(result))
        except (obstore_exc.NotFoundError, FileNotFoundError):
            return Result.fail(
                ObjectNotFoundError(
                    object_uri=uri,
                    message=f"Object not found: '{uri}'.",
                    remediation_hint="Verify the URI exists in object storage.",
                )
            )
        except obstore_exc.GenericError as exc:
            # Match FileSystemObjectStorage EOF semantics: offset >= object_size returns b""
            try:
                meta = await obstore.head_async(self._store, key)
                if offset >= int(meta["size"]):
                    return Result.ok(b"")
            except (obstore_exc.BaseError, OSError):
                pass
            return Result.fail(
                self._map_storage_error(
                    event_name="obstore_get_range_failed",
                    target=key,
                    exc=exc,
                    remediation_hint="Verify object store HTTP Range support and permissions.",
                )
            )
        except (obstore_exc.BaseError, OSError) as exc:
            return Result.fail(
                self._map_storage_error(
                    event_name="obstore_get_range_failed",
                    target=key,
                    exc=exc,
                    remediation_hint="Verify object store HTTP Range support and permissions.",
                )
            )

    async def open_read_stream(
        self,
        uri: str,
    ) -> Result[AsyncIterator[bytes], DomainError]:
        key_res = self._extract_object_key(uri)
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        key = key_res.unwrap()
        try:
            response = await obstore.get_async(self._store, key)
        except (obstore_exc.NotFoundError, FileNotFoundError):
            return Result.fail(
                ObjectNotFoundError(
                    object_uri=uri,
                    message=f"Object not found: '{uri}'.",
                    remediation_hint="Verify the URI exists in object storage.",
                )
            )
        except (obstore_exc.BaseError, OSError) as exc:
            return Result.fail(
                self._map_storage_error(
                    event_name="obstore_open_stream_failed",
                    target=key,
                    exc=exc,
                    remediation_hint="Check object storage connectivity.",
                )
            )

        async def _stream() -> AsyncIterator[bytes]:
            try:
                async for chunk in response:
                    yield bytes(chunk)
            except (obstore_exc.BaseError, OSError) as exc:
                scrubbed = scrub_string_value(str(exc))
                logger.error("obstore_read_stream_failed", key=key, error=scrubbed)
                raise OSError(f"Object storage stream read failed for '{key}': {scrubbed}") from exc

        return Result.ok(_stream())

    async def delete(self, uri: str) -> Result[bool, DomainError]:
        """Delete an object and return True iff it existed (HEAD ensures S3/MemoryStore parity)."""
        key_res = self._extract_object_key(uri)
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        key = key_res.unwrap()
        existed_res = await self.exists(uri)
        if existed_res.is_err:
            return existed_res
        if not existed_res.unwrap():
            return Result.ok(False)
        try:
            await obstore.delete_async(self._store, key)
            return Result.ok(True)
        except (obstore_exc.NotFoundError, FileNotFoundError):
            return Result.ok(False)
        except (obstore_exc.BaseError, OSError) as exc:
            return Result.fail(
                self._map_storage_error(
                    event_name="obstore_delete_failed",
                    target=key,
                    exc=exc,
                    remediation_hint="Check object storage delete permissions.",
                )
            )

    async def exists(self, uri: str) -> Result[bool, DomainError]:
        key_res = self._extract_object_key(uri)
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        key = key_res.unwrap()
        try:
            await obstore.head_async(self._store, key)
            return Result.ok(True)
        except (obstore_exc.NotFoundError, FileNotFoundError):
            return Result.ok(False)
        except (obstore_exc.BaseError, OSError) as exc:
            return Result.fail(
                self._map_storage_error(
                    event_name="obstore_exists_failed",
                    target=key,
                    exc=exc,
                    remediation_hint="Check object storage connectivity.",
                )
            )

    async def iter_keys(
        self,
        prefix: str,
        *,
        limit: int = 10_000,
    ) -> Result[tuple[str, ...], DomainError]:
        """List up to ``limit`` object keys under ``prefix`` (sorted within the returned page)."""
        if limit <= 0:
            return Result.ok(())
        key_res = self._extract_prefix_key(prefix)
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        clean_prefix = key_res.unwrap()
        try:
            found: list[str] = []
            async for batch in obstore.list(self._store, prefix=clean_prefix or None):
                for meta in batch:
                    found.append(str(meta["path"]))
                    if len(found) >= limit:
                        return Result.ok(tuple(sorted(found)))
            return Result.ok(tuple(sorted(found)))
        except (obstore_exc.BaseError, OSError) as exc:
            return Result.fail(
                self._map_storage_error(
                    event_name="obstore_list_failed",
                    target=prefix,
                    exc=exc,
                    remediation_hint="Check object storage list permissions.",
                )
            )

    @staticmethod
    def _map_storage_error(
        *,
        event_name: str,
        target: str,
        exc: obstore_exc.BaseError | OSError,
        remediation_hint: str,
    ) -> DomainError:
        safe_err = scrub_string_value(str(exc))
        logger.error(event_name, target=target, error=safe_err)
        if isinstance(exc, obstore_exc.UnauthenticatedError):
            return AuthenticationError(
                code="STORAGE_AUTH_FAILED",
                message=f"Object storage authentication failed for '{target}': {safe_err}",
                remediation_hint="Verify object storage credentials and token configuration.",
            )
        if isinstance(exc, obstore_exc.PermissionDeniedError):
            return AuthorizationError(
                code="STORAGE_PERMISSION_DENIED",
                message=f"Object storage permission denied for '{target}': {safe_err}",
                remediation_hint="Verify IAM role/bucket policy permissions for this deployment cell.",
            )
        return TransientError(
            code="STORAGE_IO_ERROR",
            message=f"Object storage operation failed for '{target}': {safe_err}",
            remediation_hint=remediation_hint,
        )
