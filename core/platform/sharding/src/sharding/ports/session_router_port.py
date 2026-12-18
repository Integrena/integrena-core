"""Segregated Write and Read Session Routing Ports for shard-routed session providers."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from typing import Protocol, TypeVar

TSession_co = TypeVar("TSession_co", covariant=True)


class TenantWriteSessionRouterPort(Protocol[TSession_co]):
    """Port yielding a transaction-local RLS Writer session bound to ``tenant_id``."""

    def tenant_session(
        self,
        *,
        tenant_id: str,
        shard_key: str,
        shard_url: str,
    ) -> AbstractAsyncContextManager[TSession_co]: ...


class TenantReadSessionRouterPort(Protocol[TSession_co]):
    """Segregated CQRS Read Port yielding a read-only RLS session bound to a Reader pool."""

    def tenant_read_session(
        self,
        *,
        tenant_id: str,
        pool_key: str,
        target_dsn: str,
    ) -> AbstractAsyncContextManager[TSession_co]: ...
