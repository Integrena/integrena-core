"""Explicit SQLAlchemy Data Mapper adapter for ``control_trusted_issuers``."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    DuplicateEntityError,
    SessionProviderPort,
    intercept_db_errors,
    run_db_read,
    run_db_write_result,
)
from identity.adapters._mappers import issuer_to_domain
from identity.adapters.models import ControlTrustedIssuerRecord
from identity.domain import TrustedIssuerConfig
from identity.ports import TrustedIssuerDirectoryPort
from seedwork import ConflictError, DomainError, Result


class SqlAlchemyTrustedIssuerDirectory(TrustedIssuerDirectoryPort):
    """Control Plane PostgreSQL adapter for ``control_trusted_issuers``."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def find_active_by_issuer_url(self, issuer_url: str) -> TrustedIssuerConfig | None:
        clean_url = issuer_url.strip().rstrip("/")
        if not clean_url:
            return None

        async def _op(session: AsyncSession) -> TrustedIssuerConfig | None:
            stmt = select(ControlTrustedIssuerRecord).where(
                ControlTrustedIssuerRecord.issuer_url == clean_url,
                ControlTrustedIssuerRecord.is_active.is_(True),
            )
            row = (await session.execute(stmt)).scalar_one_or_none()
            return issuer_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def list_active(self) -> tuple[TrustedIssuerConfig, ...]:
        async def _op(session: AsyncSession) -> tuple[TrustedIssuerConfig, ...]:
            stmt = (
                select(ControlTrustedIssuerRecord)
                .where(ControlTrustedIssuerRecord.is_active.is_(True))
                .order_by(ControlTrustedIssuerRecord.issuer_url.asc())
            )
            rows = (await session.execute(stmt)).scalars().all()
            return tuple(issuer_to_domain(r) for r in rows)

        return await run_db_read(self._db, _op)

    async def save(self, issuer: TrustedIssuerConfig) -> Result[TrustedIssuerConfig, DomainError]:
        async def _op(session: AsyncSession) -> Result[TrustedIssuerConfig, DomainError]:
            now_fallback = datetime.now(UTC)
            try:
                async with intercept_db_errors():
                    existing = await session.get(ControlTrustedIssuerRecord, issuer.id)
                    if existing is None:
                        created = issuer.created_at_utc or now_fallback
                        updated = issuer.updated_at_utc or created
                        session.add(
                            ControlTrustedIssuerRecord(
                                id=issuer.id,
                                issuer_url=issuer.issuer_url,
                                jwks_uri=issuer.jwks_uri,
                                allowed_audiences=list(issuer.allowed_audiences),
                                allowed_azp=list(issuer.allowed_azp),
                                host_header_override=issuer.host_header_override,
                                is_active=issuer.is_active,
                                created_at_utc=created,
                                updated_at_utc=updated,
                            )
                        )
                    else:
                        existing.issuer_url = issuer.issuer_url
                        existing.jwks_uri = issuer.jwks_uri
                        existing.allowed_audiences = list(issuer.allowed_audiences)
                        existing.allowed_azp = list(issuer.allowed_azp)
                        existing.host_header_override = issuer.host_header_override
                        existing.is_active = issuer.is_active
                        existing.updated_at_utc = issuer.updated_at_utc or now_fallback
                    await session.flush()
            except DuplicateEntityError as exc:
                return Result.fail(ConflictError(code="TRUSTED_ISSUER_CONFLICT", message=str(exc)))
            return Result.ok(issuer)

        return await run_db_write_result(self._db, _op)


__all__ = ["SqlAlchemyTrustedIssuerDirectory"]
