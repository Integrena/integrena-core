"""SQLAlchemy PostgreSQL OAuth2 token store with ``SELECT ... FOR UPDATE`` cross-worker locking."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC

import structlog
from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from canonical import (
    OAuth2TokenRecord,
    OAuth2TokenStorePort,
)
from energy_store.models import ConnectionOAuthTokenRecord, ConnectionRecord
from security import TokenCipherPort
from seedwork import DomainError, NotFoundError, Result, ValidationError

logger = structlog.get_logger(__name__)


def oauth2_token_to_domain(
    record: ConnectionOAuthTokenRecord,
    *,
    cipher: TokenCipherPort,
) -> Result[OAuth2TokenRecord, DomainError]:
    """Explicit Data Mapper decrypting a ``ConnectionOAuthTokenRecord`` into ``OAuth2TokenRecord``."""
    access_res = cipher.decrypt(record.access_token_ciphertext)
    if access_res.is_err:
        return Result.fail(access_res.unwrap_err())
    refresh_token: str | None = None
    if record.refresh_token_ciphertext is not None:
        refresh_res = cipher.decrypt(record.refresh_token_ciphertext)
        if refresh_res.is_err:
            return Result.fail(refresh_res.unwrap_err())
        refresh_token = refresh_res.unwrap()
    return Result.ok(
        OAuth2TokenRecord(
            connection_id=record.connection_id,
            access_token=access_res.unwrap(),
            refresh_token=refresh_token,
            token_type=record.token_type,
            expires_at_utc=record.expires_at_utc.astimezone(UTC),
            updated_at_utc=record.updated_at_utc.astimezone(UTC),
        )
    )


class SqlAlchemyOAuth2TokenRepository(OAuth2TokenStorePort):
    """PostgreSQL-backed cross-pod OAuth2 token store using parent-row ``SELECT ... FOR UPDATE``."""

    def __init__(self, session: AsyncSession, *, cipher: TokenCipherPort) -> None:
        self._session = session
        self._cipher = cipher

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
        """Lock-free fast-path read of the cached OAuth2 token for ``connection_id``."""
        clean_id = connection_id.strip()
        if not clean_id:
            return None
        row = await self._session.get(ConnectionOAuthTokenRecord, clean_id)
        if row is None:
            return None
        mapped = oauth2_token_to_domain(row, cipher=self._cipher)
        if mapped.is_err:
            logger.error(
                "oauth2_cached_token_decrypt_failed",
                connection_id=clean_id,
                error_code=mapped.unwrap_err().code,
            )
            return None
        return mapped.unwrap()

    async def refresh_under_lock(
        self,
        connection_id: str,
        refresher: Callable[
            [OAuth2TokenRecord | None],
            Awaitable[Result[OAuth2TokenRecord, DomainError]],
        ],
    ) -> Result[OAuth2TokenRecord, DomainError]:
        """Serialize token refresh across all worker pods via ``SELECT ... FOR UPDATE``."""
        clean_id = connection_id.strip()
        if not clean_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_CONNECTION_ID",
                    message="connection_id must be non-empty for OAuth2 token coordination.",
                    remediation_hint="Provide a valid connection_id.",
                )
            )

        # Verify parent connection exists without locking the connections table row (avoids
        # blocking UI test/config updates during IdP calls), then serialize per-connection token
        # refreshes via a transaction-scoped PostgreSQL advisory lock.
        parent_stmt = select(ConnectionRecord.id).where(ConnectionRecord.id == clean_id)
        parent_id = (await self._session.execute(parent_stmt)).scalar_one_or_none()
        if parent_id is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{clean_id}' does not exist.",
                    remediation_hint="Verify the connection exists before refreshing OAuth2 tokens.",
                )
            )
        advisory_lock_key = f"oauth2_refresh:{clean_id}"
        await self._session.execute(
            select(func.pg_advisory_xact_lock(func.hashtextextended(advisory_lock_key, 0)))
        )

        token_stmt = (
            select(ConnectionOAuthTokenRecord)
            .where(ConnectionOAuthTokenRecord.connection_id == clean_id)
            .with_for_update()
        )
        existing_row = (await self._session.execute(token_stmt)).scalar_one_or_none()
        current_token: OAuth2TokenRecord | None = None
        if existing_row is not None:
            mapped = oauth2_token_to_domain(existing_row, cipher=self._cipher)
            if mapped.is_ok:
                current_token = mapped.unwrap()
            else:
                logger.error(
                    "oauth2_locked_token_decrypt_failed",
                    connection_id=clean_id,
                    error_code=mapped.unwrap_err().code,
                )

        refreshed_res = await refresher(current_token)
        if refreshed_res.is_err:
            return Result.fail(refreshed_res.unwrap_err())

        new_token = refreshed_res.unwrap()
        access_ct = self._cipher.encrypt(new_token.access_token)
        refresh_ct = (
            self._cipher.encrypt(new_token.refresh_token)
            if new_token.refresh_token is not None
            else None
        )
        upsert_stmt = (
            pg_insert(ConnectionOAuthTokenRecord)
            .values(
                connection_id=clean_id,
                access_token_ciphertext=access_ct,
                refresh_token_ciphertext=refresh_ct,
                token_type=new_token.token_type,
                expires_at_utc=new_token.expires_at_utc.astimezone(UTC),
                updated_at_utc=new_token.updated_at_utc.astimezone(UTC),
            )
            .on_conflict_do_update(
                index_elements=[ConnectionOAuthTokenRecord.connection_id],
                set_={
                    "access_token_ciphertext": access_ct,
                    "refresh_token_ciphertext": refresh_ct,
                    "token_type": new_token.token_type,
                    "expires_at_utc": new_token.expires_at_utc.astimezone(UTC),
                    "updated_at_utc": new_token.updated_at_utc.astimezone(UTC),
                },
            )
        )
        await self._session.execute(upsert_stmt)
        await self._session.flush()
        return Result.ok(new_token)

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
        """Remove a cached OAuth2 token row (e.g. after credential rotation)."""
        clean_id = connection_id.strip()
        if not clean_id:
            return Result.ok(False)
        stmt = (
            delete(ConnectionOAuthTokenRecord)
            .where(ConnectionOAuthTokenRecord.connection_id == clean_id)
            .returning(ConnectionOAuthTokenRecord.connection_id)
        )
        deleted_id = (await self._session.execute(stmt)).scalar_one_or_none()
        await self._session.flush()
        return Result.ok(deleted_id is not None)


__all__ = [
    "SqlAlchemyOAuth2TokenRepository",
    "oauth2_token_to_domain",
]
