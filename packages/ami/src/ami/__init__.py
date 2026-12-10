"""100% source- and sink-agnostic AMI columnar engine package root (zero connector imports).

Concrete vendor parsers, object storage adapters, and lakehouse/OLAP sinks live in
``connectors`` and plug into these hexagonal ports at the Composition Root.
"""

from ami.ports import (
    DEFAULT_MAX_BUFFER_DECOMPRESSED_BYTES,
    DEFAULT_MAX_COMPRESSION_RATIO,
    DEFAULT_MAX_STREAM_DECOMPRESSED_BYTES,
    AmiVendorParserPort,
    ArrowStreamTransportPort,
    BatchFlusherPort,
    BatchIngestContext,
    CoalescerMetrics,
    CompressionCodec,
    DecompressionLimits,
    MeterAssetSnapshotPort,
    ObjectNotFoundError,
    ObjectStoragePort,
    QuarantineQueryFilter,
    QuarantineSinkPort,
    SilverCommitReceipt,
    SilverQueryFilter,
    SilverQueryPage,
    SilverReadingsQueryPort,
    SilverReadingsSinkPort,
    StorageLayer,
    StreamPayloadLimitExceededError,
    VendorParserRegistryPort,
    build_partitioned_key,
)

__all__ = [
    "DEFAULT_MAX_BUFFER_DECOMPRESSED_BYTES",
    "DEFAULT_MAX_COMPRESSION_RATIO",
    "DEFAULT_MAX_STREAM_DECOMPRESSED_BYTES",
    "AmiVendorParserPort",
    "ArrowStreamTransportPort",
    "BatchFlusherPort",
    "BatchIngestContext",
    "CoalescerMetrics",
    "CompressionCodec",
    "DecompressionLimits",
    "MeterAssetSnapshotPort",
    "ObjectNotFoundError",
    "ObjectStoragePort",
    "QuarantineQueryFilter",
    "QuarantineSinkPort",
    "SilverCommitReceipt",
    "SilverQueryFilter",
    "SilverQueryPage",
    "SilverReadingsQueryPort",
    "SilverReadingsSinkPort",
    "StorageLayer",
    "StreamPayloadLimitExceededError",
    "VendorParserRegistryPort",
    "build_partitioned_key",
]
