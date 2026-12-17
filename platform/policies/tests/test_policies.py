"""Unit and narrow integration tests for platform/policies generic Policy Registry."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider
from policies import (
    DatabaseProviderPolicyRepository,
    Policy,
    PolicyFieldSpec,
    PolicyFieldType,
    PolicyTypeDescriptor,
    PolicyTypeRegistry,
    SqlAlchemyPolicyRepository,
)
from seedwork import DomainError, JsonDict, Result, ValidationError, generate_id


def _validate_sample_config(config: JsonDict) -> Result[JsonDict, DomainError]:
    max_retries = config.get("max_retries", 3)
    if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 1:
        return Result.fail(
            ValidationError(
                code="INVALID_MAX_RETRIES",
                message="max_retries must be a positive integer.",
                remediation_hint="Set max_retries >= 1.",
            )
        )
    return Result.ok(
        {"max_retries": max_retries, "enabled_flag": bool(config.get("enabled_flag", True))}
    )


def _sample_descriptor() -> PolicyTypeDescriptor:
    return PolicyTypeDescriptor(
        policy_type="demo.retry_rule",
        display_name="Demo Retry Policy",
        description="Generic retry bounds for test workflows.",
        category="Testing",
        default_config={"max_retries": 3, "enabled_flag": True},
        fields=(
            PolicyFieldSpec(
                key="max_retries",
                label="Max Retries",
                field_type=PolicyFieldType.INTEGER,
                default_value=3,
                min_value=1,
            ),
            PolicyFieldSpec(
                key="enabled_flag",
                label="Enabled",
                field_type=PolicyFieldType.BOOLEAN,
                default_value=True,
            ),
        ),
        validator=_validate_sample_config,
    )


@pytest_asyncio.fixture
async def policy_db_session() -> AsyncIterator[AsyncSession]:
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    provider = DatabaseProvider.from_url(url)
    try:
        async with provider.engine.connect() as connection:
            outer_tx = await connection.begin()
            session = AsyncSession(
                bind=connection,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            )
            try:
                yield session
            finally:
                await session.close()
                await outer_tx.rollback()
    finally:
        await provider.close()


@pytest.mark.unit
def test_policy_registry_lifecycle_validates_versioned_policy() -> None:
    registry = PolicyTypeRegistry((_sample_descriptor(),))
    assert len(registry.list_types()) == 1
    assert registry.get("demo.retry_rule") is not None

    created_res = registry.create_validated_policy(
        policy_key="standard_retry",
        name="Standard Retry Policy",
        policy_type="demo.retry_rule",
        config_json={"max_retries": 5},
        description="Default retries",
        updated_by="ops-user",
        now_utc=datetime(2026, 6, 1, 10, 0, tzinfo=UTC),
    )
    assert created_res.is_ok
    policy = created_res.unwrap()
    assert policy.id.startswith("ig_pol_")
    assert policy.version == 1
    assert policy.config_json == {"max_retries": 5, "enabled_flag": True}

    updated_res = registry.update_validated_policy(
        policy,
        name="Strict Retry Policy",
        config_json={"max_retries": 2, "enabled_flag": False},
        updated_by="ops-admin",
        now_utc=datetime(2026, 6, 1, 11, 0, tzinfo=UTC),
    )
    assert updated_res.is_ok
    updated = updated_res.unwrap()
    assert updated.version == 2
    assert updated.name == "Strict Retry Policy"
    assert updated.config_json == {"max_retries": 2, "enabled_flag": False}


@pytest.mark.unit
def test_policy_registry_rejects_unregistered_type_or_invalid_config() -> None:
    registry = PolicyTypeRegistry((_sample_descriptor(),))
    missing = registry.create_validated_policy(
        policy_key="bad_type_key",
        name="Missing Type",
        policy_type="unknown.policy",
        config_json={},
    )
    assert missing.is_err
    assert missing.unwrap_err().code == "POLICY_TYPE_NOT_REGISTERED"

    invalid = registry.create_validated_policy(
        policy_key="bad_cfg",
        name="Bad Config",
        policy_type="demo.retry_rule",
        config_json={"max_retries": 0},
    )
    assert invalid.is_err
    assert invalid.unwrap_err().code == "INVALID_MAX_RETRIES"


@pytest.mark.unit
def test_policy_create_rejects_invalid_key_or_blank_name() -> None:
    bad_key = Policy.create(
        policy_key="INVALID KEY!",
        name="Valid Name",
        policy_type="demo.retry_rule",
        config_json={},
    )
    assert bad_key.is_err
    assert bad_key.unwrap_err().code == "INVALID_POLICY_KEY"

    bad_name = Policy.create(
        policy_key="valid_key",
        name="   ",
        policy_type="demo.retry_rule",
        config_json={},
    )
    assert bad_name.is_err
    assert bad_name.unwrap_err().code == "INVALID_POLICY_NAME"

    naive_ts = Policy.create(
        policy_key="valid_key",
        name="Valid Name",
        policy_type="demo.retry_rule",
        config_json={},
        now_utc=datetime(2026, 6, 1, 10, 0),
    )
    assert naive_ts.is_err
    assert naive_ts.unwrap_err().code == "NAIVE_TIMESTAMP"

    oversized_scope = Policy.create(
        policy_key="valid_key",
        name="Valid Name",
        policy_type="demo.retry_rule",
        config_json={},
        scope_json={f"k{i}": i for i in range(40)},
    )
    assert oversized_scope.is_err
    assert oversized_scope.unwrap_err().code == "INVALID_POLICY_SCOPE"


@pytest.mark.narrow_integration
async def test_sqlalchemy_policy_repository_crud_roundtrip(
    policy_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyPolicyRepository(policy_db_session)
    registry = PolicyTypeRegistry((_sample_descriptor(),))
    policy = registry.create_validated_policy(
        policy_key="repo_roundtrip_policy",
        name="Repo Roundtrip Policy",
        policy_type="demo.retry_rule",
        config_json={"max_retries": 4},
        scope_json={"region": "west"},
        updated_by="tester",
    ).unwrap()

    saved = (await repo.save(policy)).unwrap()
    assert saved.id == policy.id
    assert saved.scope_json == {"region": "west"}

    fetched = await repo.get_by_key("repo_roundtrip_policy")
    assert fetched is not None
    assert fetched.name == "Repo Roundtrip Policy"

    by_id = await repo.get_by_id(saved.id)
    assert by_id is not None
    assert by_id.policy_key == "repo_roundtrip_policy"

    listed = await repo.list_policies(policy_type="demo.retry_rule", active_only=True)
    assert any(p.id == saved.id for p in listed)

    updated = registry.update_validated_policy(
        saved,
        name="Updated Roundtrip Policy",
        config_json={"max_retries": 7},
        updated_by="tester2",
    ).unwrap()
    persisted = (await repo.save(updated)).unwrap()
    assert persisted.version == 2
    assert persisted.name == "Updated Roundtrip Policy"

    deleted = (await repo.delete(saved.id)).unwrap()
    assert deleted is True
    assert await repo.get_by_id(saved.id) is None
    assert (await repo.delete(saved.id)).unwrap() is False


@pytest.mark.narrow_integration
async def test_sqlalchemy_policy_repository_rejects_duplicate_policy_key(
    policy_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyPolicyRepository(policy_db_session)
    registry = PolicyTypeRegistry((_sample_descriptor(),))
    first = registry.create_validated_policy(
        policy_key="conflict_policy_key",
        name="First Policy",
        policy_type="demo.retry_rule",
        config_json={"max_retries": 3},
        updated_by="tester",
    ).unwrap()
    (await repo.save(first)).unwrap()

    duplicate_post = registry.create_validated_policy(
        policy_key="conflict_policy_key",
        name="Duplicate Policy",
        policy_type="demo.retry_rule",
        config_json={"max_retries": 9},
        updated_by="attacker",
    ).unwrap()
    dup_res = await repo.save(duplicate_post)
    assert dup_res.is_err
    assert dup_res.unwrap_err().code == "DUPLICATE_POLICY"


@pytest.mark.narrow_integration
async def test_sqlalchemy_policy_repository_rejects_policy_type_mutation(
    policy_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyPolicyRepository(policy_db_session)
    registry = PolicyTypeRegistry((_sample_descriptor(),))
    saved = (
        await repo.save(
            registry.create_validated_policy(
                policy_key="type_guard_policy",
                name="Type Guard Policy",
                policy_type="demo.retry_rule",
                config_json={"max_retries": 3},
                updated_by="tester",
            ).unwrap()
        )
    ).unwrap()

    wrong_type = replace(saved, policy_type="demo.other_type", version=saved.version + 1)
    type_res = await repo.save(wrong_type)
    assert type_res.is_err
    assert type_res.unwrap_err().code == "POLICY_TYPE_IMMUTABLE"


@pytest.mark.narrow_integration
async def test_sqlalchemy_policy_repository_rejects_stale_version_or_resurrection(
    policy_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyPolicyRepository(policy_db_session)
    registry = PolicyTypeRegistry((_sample_descriptor(),))
    saved = (
        await repo.save(
            registry.create_validated_policy(
                policy_key="ver_guard_policy",
                name="Version Guard Policy",
                policy_type="demo.retry_rule",
                config_json={"max_retries": 3},
                updated_by="tester",
            ).unwrap()
        )
    ).unwrap()

    stale_version = replace(saved, name="Stale Write", version=saved.version)
    ver_res = await repo.save(stale_version)
    assert ver_res.is_err
    assert ver_res.unwrap_err().code == "POLICY_VERSION_CONFLICT"

    (await repo.delete(saved.id)).unwrap()
    resurrect = replace(saved, name="Resurrected", version=2)
    resurrect_res = await repo.save(resurrect)
    assert resurrect_res.is_err
    assert resurrect_res.unwrap_err().code == "POLICY_VERSION_CONFLICT"


@pytest.mark.narrow_integration
async def test_database_provider_policy_repository_roundtrip() -> None:
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    provider = DatabaseProvider.from_url(url)
    repo = DatabaseProviderPolicyRepository(provider)
    registry = PolicyTypeRegistry((_sample_descriptor(),))
    unique_key = f"db_prov_{generate_id('t').lower()}"
    policy = registry.create_validated_policy(
        policy_key=unique_key,
        name="DB Provider Roundtrip",
        policy_type="demo.retry_rule",
        config_json={"max_retries": 6},
        updated_by="tester",
    ).unwrap()
    try:
        saved = (await repo.save(policy)).unwrap()
        assert (await repo.get_by_id(saved.id)) is not None
        assert (await repo.get_by_key(unique_key)) is not None
        listed = await repo.list_policies(policy_type="demo.retry_rule")
        assert any(p.id == saved.id for p in listed)
        dup = registry.create_validated_policy(
            policy_key=unique_key,
            name="Duplicate",
            policy_type="demo.retry_rule",
            config_json={"max_retries": 1},
        ).unwrap()
        assert (await repo.save(dup)).is_err
    finally:
        await repo.delete(policy.id)
        await provider.close()


@pytest.mark.narrow_integration
async def test_sqlalchemy_policy_repository_for_update_rejects_blank_lookup(
    policy_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyPolicyRepository(policy_db_session)
    blank_res = await repo.get_by_id_or_key_for_update(policy_id="   ", policy_key=" ")
    assert blank_res.is_err
    assert blank_res.unwrap_err().code == "INVALID_POLICY_LOOKUP"
