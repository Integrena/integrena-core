"""Platform object storage capability: pure, zero-SDK hexagonal storage ports.

Submodules requiring heavier dependencies are imported explicitly so importing ``storage``
never loads ``pyarrow``, ``structlog``, or ``obstore`` into lightweight callers:
- ``storage.codecs``: PyArrow C++ streaming compression/decompression bomb-guarded codecs
- ``storage.claim_check``: Large-payload Claim-Check pointer router
- ``storage.adapters``: Concrete ``ObstoreObjectStorage`` & ``FileSystemObjectStorage`` adapters
"""

from storage.ports import (
    DEFAULT_MAX_BUFFER_DECOMPRESSED_BYTES,
    DEFAULT_MAX_COMPRESSION_RATIO,
    DEFAULT_MAX_STREAM_DECOMPRESSED_BYTES,
    ClaimCheckEnvelope,
    ClaimCheckMode,
    ClaimCheckPort,
    CompressionCodec,
    DecompressionLimits,
    ObjectNotFoundError,
    ObjectStoragePort,
    StorageLayer,
    build_partitioned_key,
)

__all__ = [
    "DEFAULT_MAX_BUFFER_DECOMPRESSED_BYTES",
    "DEFAULT_MAX_COMPRESSION_RATIO",
    "DEFAULT_MAX_STREAM_DECOMPRESSED_BYTES",
    "ClaimCheckEnvelope",
    "ClaimCheckMode",
    "ClaimCheckPort",
    "CompressionCodec",
    "DecompressionLimits",
    "ObjectNotFoundError",
    "ObjectStoragePort",
    "StorageLayer",
    "build_partitioned_key",
]
