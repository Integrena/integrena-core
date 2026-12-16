"""Pure hexagonal SFTP transfer port and receipt DTOs."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


class SftpTransferError(Exception):
    """Typed infrastructure error raised by SFTP transfer adapters (e.g. asyncssh)."""


@dataclass(frozen=True)
class SftpUploadReceipt:
    """Receipt produced after an atomic remote SFTP upload (.tmp -> rename)."""

    remote_path: str
    bytes_written: int
    payload_sha256: str


class SftpTransferPort(Protocol):
    """Low-level async SFTP session operations injected into SftpOutboundClient."""

    async def write_bytes(self, remote_path: str, payload: bytes) -> None: ...

    async def rename(self, source_path: str, target_path: str) -> None: ...

    async def remove(self, remote_path: str) -> None: ...
