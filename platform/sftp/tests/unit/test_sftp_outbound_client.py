"""Pure unit tests for platform/sftp hardened atomic upload client and path containment."""

from __future__ import annotations

import asyncio

import pytest

from sftp import (
    SftpDeliveryPolicy,
    SftpOutboundClient,
    SftpTransferError,
)


class _FakeSftpTransfer:
    def __init__(
        self,
        *,
        fail_rename_message: str | None = None,
        cancel_on_rename: bool = False,
        fail_remove: bool = False,
    ) -> None:
        self.files: dict[str, bytes] = {}
        self.removed: list[str] = []
        self._fail_rename_message = fail_rename_message
        self._cancel_on_rename = cancel_on_rename
        self._fail_remove = fail_remove

    async def write_bytes(self, remote_path: str, payload: bytes) -> None:
        self.files[remote_path] = payload

    async def rename(self, source_path: str, target_path: str) -> None:
        if self._cancel_on_rename:
            raise asyncio.CancelledError
        if self._fail_rename_message is not None:
            raise SftpTransferError(self._fail_rename_message)
        self.files[target_path] = self.files.pop(source_path)

    async def remove(self, remote_path: str) -> None:
        self.removed.append(remote_path)
        if self._fail_remove:
            raise SftpTransferError("cleanup permission denied")
        self.files.pop(remote_path, None)


@pytest.mark.unit
def test_sftp_delivery_policy_rejects_root_directory() -> None:
    with pytest.raises(ValueError, match="root"):
        SftpDeliveryPolicy(remote_base_dir="/")


@pytest.mark.unit
def test_sftp_delivery_policy_rejects_double_slash_path() -> None:
    with pytest.raises(ValueError, match="clean absolute POSIX path"):
        SftpDeliveryPolicy(remote_base_dir="//outbound/drops")


@pytest.mark.unit
def test_sftp_delivery_policy_rejects_trailing_control_characters() -> None:
    with pytest.raises(ValueError, match="control characters"):
        SftpDeliveryPolicy(remote_base_dir="/outbound/drops\r\n")


@pytest.mark.unit
def test_sftp_delivery_policy_rejects_empty_allowed_extensions() -> None:
    with pytest.raises(ValueError, match="allowed_extensions"):
        SftpDeliveryPolicy(remote_base_dir="/outbound/drops", allowed_extensions=frozenset())


@pytest.mark.unit
def test_sftp_delivery_policy_rejects_boolean_max_file_bytes() -> None:
    with pytest.raises(ValueError, match="max_file_bytes"):
        SftpDeliveryPolicy(remote_base_dir="/outbound/drops", max_file_bytes=True)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sftp_outbound_client_uploads_atomically() -> None:
    transfer = _FakeSftpTransfer()
    client = SftpOutboundClient(transfer, SftpDeliveryPolicy(remote_base_dir="/outbound/drops"))
    receipt = (
        await client.upload_atomic(relative_key="2026-11-01/batch_1.csv", payload=b"a,b\n1,2\n")
    ).unwrap()
    assert receipt.remote_path == "/outbound/drops/2026-11-01/batch_1.csv"
    assert transfer.files[receipt.remote_path] == b"a,b\n1,2\n"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sftp_outbound_client_blocks_path_traversal() -> None:
    transfer = _FakeSftpTransfer()
    client = SftpOutboundClient(transfer, SftpDeliveryPolicy(remote_base_dir="/outbound/drops"))
    for bad_key in (".ssh/keys.csv", "../../etc/passwd.csv", "2026-11-01\n/batch.csv"):
        assert (
            await client.upload_atomic(relative_key=bad_key, payload=b"x")
        ).unwrap_err().code == "SFTP_PATH_TRAVERSAL_BLOCKED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sftp_outbound_client_rejects_disallowed_extension() -> None:
    transfer = _FakeSftpTransfer()
    client = SftpOutboundClient(transfer, SftpDeliveryPolicy(remote_base_dir="/outbound/drops"))
    assert (
        await client.upload_atomic(relative_key="2026-11-01/evil.exe", payload=b"x")
    ).unwrap_err().code == "SFTP_DISALLOWED_EXTENSION"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sftp_outbound_client_rejects_oversized_payload() -> None:
    transfer = _FakeSftpTransfer()
    client = SftpOutboundClient(
        transfer, SftpDeliveryPolicy(remote_base_dir="/outbound/drops", max_file_bytes=4)
    )
    res = await client.upload_atomic(relative_key="ok.csv", payload=b"12345")
    assert res.is_err
    assert res.unwrap_err().code == "SFTP_PAYLOAD_TOO_LARGE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sftp_outbound_client_rejects_overlong_filename() -> None:
    transfer = _FakeSftpTransfer()
    client = SftpOutboundClient(transfer, SftpDeliveryPolicy(remote_base_dir="/outbound/drops"))
    long_name = f"{'a' * 240}.csv"
    res = await client.upload_atomic(relative_key=long_name, payload=b"1")
    assert res.is_err
    assert res.unwrap_err().code == "SFTP_FILENAME_TOO_LONG"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sftp_outbound_client_cleans_staging_file_on_transfer_error_and_scrubs_secret() -> (
    None
):
    fail_transfer = _FakeSftpTransfer(
        fail_rename_message="remote disk full Bearer super-secret-sftp-token",
        fail_remove=True,
    )
    fail_client = SftpOutboundClient(
        fail_transfer, SftpDeliveryPolicy(remote_base_dir="/outbound/drops")
    )
    res = await fail_client.upload_atomic(relative_key="ok.csv", payload=b"123")
    assert res.is_err
    assert res.unwrap_err().code == "SFTP_UPLOAD_FAILED"
    assert "super-secret-sftp-token" not in res.unwrap_err().message
    assert len(fail_transfer.removed) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sftp_outbound_client_cleans_staging_file_on_cancel() -> None:
    cancel_transfer = _FakeSftpTransfer(cancel_on_rename=True)
    cancel_client = SftpOutboundClient(
        cancel_transfer, SftpDeliveryPolicy(remote_base_dir="/outbound/drops")
    )
    with pytest.raises(asyncio.CancelledError):
        await cancel_client.upload_atomic(relative_key="cancel.csv", payload=b"123")
    assert len(cancel_transfer.removed) == 1
