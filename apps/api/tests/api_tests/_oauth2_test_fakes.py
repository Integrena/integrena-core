"""In-memory OAuth2 token store fake for connections OAuth2 lifecycle tests."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from http_client import OAuth2TokenRecord, OAuth2TokenStorePort
from seedwork import DomainError, Result


class InMemoryOAuth2TokenStore(OAuth2TokenStorePort):
    """Thread/task-safe in-memory OAuth2 token cache fake with delete tracking."""

    def __init__(self, initial: OAuth2TokenRecord | None = None) -> None:
        self._lock = asyncio.Lock()
        self.tokens: dict[str, OAuth2TokenRecord] = {}
        if initial is not None:
            self.tokens[initial.connection_id] = initial
        self.deleted_ids: list[str] = []

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
        return self.tokens.get(connection_id)

    async def refresh_under_lock(
        self,
        connection_id: str,
        refresher: Callable[
            [OAuth2TokenRecord | None],
            Awaitable[Result[OAuth2TokenRecord, DomainError]],
        ],
    ) -> Result[OAuth2TokenRecord, DomainError]:
        async with self._lock:
            res = await refresher(self.tokens.get(connection_id))
            if res.is_ok:
                self.tokens[connection_id] = res.unwrap()
            return res

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
        self.deleted_ids.append(connection_id)
        return Result.ok(self.tokens.pop(connection_id, None) is not None)
