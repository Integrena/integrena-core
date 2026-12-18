"""Explicit SQLAlchemy Data Mapper adapter for ``control_email_domain_routes``."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    DuplicateEntityError,
    SessionProviderPort,
    intercept_db_errors,
    run_db_read,
    run_db_write_result,
)
from identity.adapters._mappers import route_to_domain
from identity.adapters.models import ControlEmailDomainRouteRecord
from identity.domain import EmailDomainRoute
from identity.ports import EmailDomainRouteRepositoryPort
from seedwork import ConflictError, DomainError, Result


class SqlAlchemyEmailDomainRouteRepository(EmailDomainRouteRepositoryPort):
    """Control Plane PostgreSQL adapter for ``control_email_domain_routes``."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def find_by_domain(self, domain: str) -> EmailDomainRoute | None:
        clean_domain = domain.strip().lower()
        if not clean_domain:
            return None

        async def _op(session: AsyncSession) -> EmailDomainRoute | None:
            stmt = select(ControlEmailDomainRouteRecord).where(
                ControlEmailDomainRouteRecord.domain == clean_domain
            )
            row = (await session.execute(stmt)).scalar_one_or_none()
            return route_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def save(self, route: EmailDomainRoute) -> Result[EmailDomainRoute, DomainError]:
        async def _op(session: AsyncSession) -> Result[EmailDomainRoute, DomainError]:
            try:
                async with intercept_db_errors():
                    existing = await session.get(ControlEmailDomainRouteRecord, route.id)
                    if existing is None:
                        session.add(
                            ControlEmailDomainRouteRecord(
                                id=route.id,
                                domain=route.domain,
                                tenant_id=route.tenant_id,
                                idp_issuer=route.idp_issuer,
                                idp_realm_name=route.idp_realm_name,
                                sso_enforced=route.sso_enforced,
                                verified_at_utc=route.verified_at_utc,
                                created_at_utc=route.created_at_utc,
                            )
                        )
                    else:
                        existing.tenant_id = route.tenant_id
                        existing.idp_issuer = route.idp_issuer
                        existing.idp_realm_name = route.idp_realm_name
                        existing.sso_enforced = route.sso_enforced
                        existing.verified_at_utc = route.verified_at_utc
                    await session.flush()
            except DuplicateEntityError as exc:
                return Result.fail(ConflictError(code="EMAIL_DOMAIN_CONFLICT", message=str(exc)))
            return Result.ok(route)

        return await run_db_write_result(self._db, _op)


__all__ = ["SqlAlchemyEmailDomainRouteRepository"]
