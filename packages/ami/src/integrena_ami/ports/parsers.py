"""Hexagonal streaming vendor parser and parser-registry ports for AMI Bronze BinaryIO streams."""

from __future__ import annotations

from collections.abc import Iterator
from typing import BinaryIO, Protocol

import pyarrow as pa

from integrena_ami.ports.storage import BatchIngestContext
from integrena_canonical import DomainError, HesVendor, Result


class AmiVendorParserPort(Protocol):
    """Streams raw Bronze vendor BinaryIO payloads into bounded-RAM PyArrow RecordBatch chunks.

    Every emitted RecordBatch conforms strictly to ``RAW_PARSED_SCHEMA`` and preserves
    ``raw_byte_offset`` + ``raw_byte_length`` for O(1) Byte-Range Bronze inspection.
    """

    @property
    def vendor_key(self) -> str: ...

    def parse_stream(
        self,
        stream: BinaryIO,
        context: BatchIngestContext,
        *,
        chunk_size: int = 50_000,
    ) -> Result[Iterator[pa.RecordBatch], DomainError]: ...


class VendorParserRegistryPort(Protocol):
    """Abstract registry resolving HES vendor keys to streaming AmiVendorParserPort adapters."""

    def resolve(self, vendor: HesVendor | str) -> Result[AmiVendorParserPort, DomainError]: ...
