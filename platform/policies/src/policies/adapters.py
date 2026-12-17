"""Explicit SQLAlchemy Data Mapper adapters for the generic Platform Policy Registry."""

from __future__ import annotations

from sqlalchemy import ColumnElement, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DatabaseError, DuplicateEntityError
from database.interceptors import intercept_db_errors
from database.provider import DatabaseProvider
from database.runners import run_db_read, run_db_write_result
from policies.domain import Policy, policy_key_immutable_error
from policies.models import PolicyRecord
from policies.ports import PolicyRepositoryPort, TransactionalPolicyRepositoryPort
from seedwork import ConflictError, DomainError, Result, ValidationError


def policy_to_domain(record: PolicyRecord) -> Policy:
    return Policy(
        id=record.id,
        policy_key=record.policy_key,
        name=record.name,
        policy_type=record.policy_type,
        description=record.description,
        scope_json=dict(record.scope_json),
        config_json=dict(record.config_json),
        version=record.version,
        is_active=record.is_active,
        updated_by=record.updated_by,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
    )


def policy_to_record(policy: Policy) -> PolicyRecord:
    return PolicyRecord(
        id=policy.id,
        policy_key=policy.policy_key,
        name=policy.name,
        policy_type=policy.policy_type,
        description=policy.description,
        scope_json=dict(policy.scope_json),
        config_json=dict(policy.config_json),
        version=policy.version,
        is_active=policy.is_active,
        updated_by=policy.updated_by,
        created_at_utc=policy.created_at_utc,
        updated_at_utc=policy.updated_at_utc,
    )


class SqlAlchemyPolicyRepository(TransactionalPolicyRepositoryPort):
    """Session-scoped PostgreSQL repository for generic named policies."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, policy_id: str) -> Policy | None:
        stmt = select(PolicyRecord).where(PolicyRecord.id == policy_id.strip())
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else policy_to_domain(record)

    async def get_by_key(self, policy_key: str) -> Policy | None:
        stmt = select(PolicyRecord).where(PolicyRecord.policy_key == policy_key.strip().lower())
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else policy_to_domain(record)

    async def get_by_id_or_key_for_update(
        self, *, policy_id: str, policy_key: str
    ) -> Result[Policy | None, DomainError]:
        clean_id = policy_id.strip()
        clean_key = policy_key.strip().lower()
        predicates: list[ColumnElement[bool]] = []
        if clean_id:
            predicates.append(PolicyRecord.id == clean_id)
        if clean_key:
            predicates.append(PolicyRecord.policy_key == clean_key)
        if not predicates:
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_LOOKUP",
                    message="At least one of policy_id or policy_key must be non-empty.",
                    remediation_hint="Provide a non-blank policy_id or policy_key.",
                )
            )
        where_clause = predicates[0] if len(predicates) == 1 else or_(*predicates)
        stmt = (
            select(PolicyRecord)
            .where(where_clause)
            .order_by(PolicyRecord.id.asc())
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing_rows = (await self._session.execute(stmt)).scalars().all()
        if len(existing_rows) > 1:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_POLICY",
                    message=f"Policy '{clean_key or clean_id}' conflicts with an existing row.",
                    remediation_hint="Update the existing policy without duplicating policy_key.",
                )
            )
        return Result.ok(policy_to_domain(existing_rows[0]) if existing_rows else None)

    async def list_policies(
        self,
        *,
        policy_type: str | None = None,
        active_only: bool = False,
    ) -> tuple[Policy, ...]:
        stmt = select(PolicyRecord).order_by(
            PolicyRecord.policy_type.asc(),
            PolicyRecord.name.asc(),
            PolicyRecord.id.asc(),
        )
        if policy_type is not None and policy_type.strip():
            stmt = stmt.where(PolicyRecord.policy_type == policy_type.strip().lower())
        if active_only:
            stmt = stmt.where(PolicyRecord.is_active.is_(True))
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(policy_to_domain(row) for row in rows)

    async def save(self, policy: Policy) -> Result[Policy, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                stmt = (
                    select(PolicyRecord)
                    .where(
                        or_(
                            PolicyRecord.id == policy.id,
                            PolicyRecord.policy_key == policy.policy_key,
                        )
                    )
                    .order_by(PolicyRecord.id.asc())
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
                existing_rows = (await self._session.execute(stmt)).scalars().all()
                if len(existing_rows) > 1:
                    return Result.fail(
                        ConflictError(
                            code="DUPLICATE_POLICY",
                            message=f"Policy '{policy.policy_key}' conflicts with an existing row.",
                            remediation_hint="Update the existing policy without duplicating policy_key.",
                        )
                    )
                existing = existing_rows[0] if existing_rows else None
                if existing is None:
                    if policy.version != 1:
                        return Result.fail(
                            ConflictError(
                                code="POLICY_VERSION_CONFLICT",
                                message=(
                                    f"Cannot update missing policy '{policy.id}' at version "
                                    f"{policy.version}; it may have been deleted."
                                ),
                                remediation_hint="Reload the policy or create a new one at version 1.",
                            )
                        )
                    record = policy_to_record(policy)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(policy_to_domain(record))
                if existing.id != policy.id:
                    return Result.fail(
                        ConflictError(
                            code="DUPLICATE_POLICY",
                            message=f"Policy with key '{policy.policy_key}' already exists.",
                            remediation_hint="Choose a unique policy_key or update the existing policy.",
                        )
                    )
                if existing.policy_key != policy.policy_key:
                    return Result.fail(
                        policy_key_immutable_error(policy_to_domain(existing), policy.policy_key)
                    )
                if existing.policy_type != policy.policy_type:
                    return Result.fail(
                        ConflictError(
                            code="POLICY_TYPE_IMMUTABLE",
                            message=(
                                f"Policy '{existing.id}' has immutable policy_type "
                                f"'{existing.policy_type}' and cannot be changed to '{policy.policy_type}'."
                            ),
                            remediation_hint="Create a new policy for a different policy_type.",
                        )
                    )
                if policy.version != existing.version + 1:
                    return Result.fail(
                        ConflictError(
                            code="POLICY_VERSION_CONFLICT",
                            message=(
                                f"Policy '{existing.id}' is at version {existing.version}; "
                                f"expected update version {existing.version + 1}, got {policy.version}."
                            ),
                            remediation_hint="Reload the latest policy version before applying updates.",
                        )
                    )
                existing.name = policy.name
                existing.description = policy.description
                existing.scope_json = dict(policy.scope_json)
                existing.config_json = dict(policy.config_json)
                existing.version = policy.version
                existing.is_active = policy.is_active
                existing.updated_by = policy.updated_by
                existing.updated_at_utc = policy.updated_at_utc
                await self._session.flush()
                return Result.ok(policy_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_POLICY",
                    message=f"Policy with key '{policy.policy_key}' already exists.",
                    remediation_hint="Choose a unique policy_key or update the existing policy.",
                )
            )
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_STATE",
                    message=f"Policy violated database constraints: {exc}",
                    remediation_hint="Verify policy key, name, and configuration payload.",
                )
            )

    async def delete(self, policy_id: str) -> Result[bool, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = (
                    await self._session.execute(
                        select(PolicyRecord)
                        .where(PolicyRecord.id == policy_id.strip())
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                ).scalar_one_or_none()
                if existing is None:
                    return Result.ok(False)
                await self._session.delete(existing)
                await self._session.flush()
                return Result.ok(True)
        except DatabaseError as exc:
            return Result.fail(
                ConflictError(
                    code="POLICY_DELETE_FAILED",
                    message=f"Could not delete policy '{policy_id}': {exc}",
                    remediation_hint="Retry deleting the policy.",
                )
            )


class DatabaseProviderPolicyRepository(PolicyRepositoryPort):
    """Per-operation DatabaseProvider-backed PolicyRepositoryPort for API & worker lifespans."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db_provider = db_provider

    async def get_by_id(self, policy_id: str) -> Policy | None:
        return await run_db_read(
            self._db_provider,
            lambda session: SqlAlchemyPolicyRepository(session).get_by_id(policy_id),
        )

    async def get_by_key(self, policy_key: str) -> Policy | None:
        return await run_db_read(
            self._db_provider,
            lambda session: SqlAlchemyPolicyRepository(session).get_by_key(policy_key),
        )

    async def list_policies(
        self,
        *,
        policy_type: str | None = None,
        active_only: bool = False,
    ) -> tuple[Policy, ...]:
        return await run_db_read(
            self._db_provider,
            lambda session: SqlAlchemyPolicyRepository(session).list_policies(
                policy_type=policy_type,
                active_only=active_only,
            ),
        )

    async def save(self, policy: Policy) -> Result[Policy, DomainError]:
        return await run_db_write_result(
            self._db_provider,
            lambda session: SqlAlchemyPolicyRepository(session).save(policy),
        )

    async def delete(self, policy_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db_provider,
            lambda session: SqlAlchemyPolicyRepository(session).delete(policy_id),
        )
