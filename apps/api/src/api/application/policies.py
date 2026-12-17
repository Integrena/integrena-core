"""Co-located CQRS use cases for the generic Platform Policy Registry API."""

from __future__ import annotations

from dataclasses import dataclass

from api.ports import AuthenticatedOperator, PlatformOpsStorePort
from audit import OperatorAuditEntry, PlatformAuditAction
from http_api import validate_operator_reason
from policies import (
    Policy,
    PolicyRepositoryPort,
    PolicyTypeDescriptor,
    PolicyTypeRegistry,
)
from seedwork import UNSET, ConflictError, DomainError, JsonDict, NotFoundError, Result, UnsetType


@dataclass(frozen=True)
class ListPoliciesQuery:
    policy_type: str | None = None
    active_only: bool = False


@dataclass(frozen=True)
class CreatePolicyCommand:
    policy_key: str
    name: str
    policy_type: str
    config_json: JsonDict
    reason: str
    description: str = ""
    scope_json: JsonDict | None = None
    is_active: bool = True


@dataclass(frozen=True)
class UpdatePolicyCommand:
    policy_id: str
    reason: str
    name: str | UnsetType = UNSET
    description: str | UnsetType = UNSET
    scope_json: JsonDict | UnsetType = UNSET
    config_json: JsonDict | UnsetType = UNSET
    is_active: bool | UnsetType = UNSET


@dataclass(frozen=True)
class DeletePolicyCommand:
    policy_id: str
    reason: str


@dataclass(frozen=True)
class DeletePolicyResultDTO:
    deleted: bool
    policy_id: str


class ListPolicyTypesUseCase:
    """List all IoC-registered policy types and their schema-driven UI field definitions."""

    def __init__(self, *, policy_registry: PolicyTypeRegistry) -> None:
        self._registry = policy_registry

    def execute(self) -> tuple[PolicyTypeDescriptor, ...]:
        return self._registry.list_types()


class ListPoliciesUseCase:
    """List named policies stored in the generic Platform Policy Registry."""

    def __init__(self, *, policy_repo: PolicyRepositoryPort) -> None:
        self._repo = policy_repo

    async def execute(self, query: ListPoliciesQuery) -> Result[tuple[Policy, ...], DomainError]:
        policies = await self._repo.list_policies(
            policy_type=query.policy_type,
            active_only=query.active_only,
        )
        return Result.ok(policies)


class GetPolicyUseCase:
    """Fetch a single policy by its ID or unique policy_key."""

    def __init__(self, *, policy_repo: PolicyRepositoryPort) -> None:
        self._repo = policy_repo

    async def execute(self, policy_id_or_key: str) -> Result[Policy, DomainError]:
        cleaned = policy_id_or_key.strip()
        policy = await self._repo.get_by_id(cleaned)
        if policy is None:
            policy = await self._repo.get_by_key(cleaned)
        if policy is None:
            return Result.fail(
                NotFoundError(
                    code="POLICY_NOT_FOUND",
                    message=f"Policy '{cleaned}' was not found.",
                    remediation_hint="Verify the policy ID or key via GET /api/v1/policies.",
                )
            )
        return Result.ok(policy)


class CreatePolicyUseCase:
    """Validate against the registered PolicyTypeDescriptor, persist, and audit a new policy."""

    def __init__(
        self,
        *,
        policy_repo: PolicyRepositoryPort,
        policy_registry: PolicyTypeRegistry,
        ops_store: PlatformOpsStorePort,
    ) -> None:
        self._repo = policy_repo
        self._registry = policy_registry
        self._ops = ops_store

    async def execute(
        self,
        command: CreatePolicyCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[Policy, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        created_res = self._registry.create_validated_policy(
            policy_key=command.policy_key,
            name=command.name,
            policy_type=command.policy_type,
            config_json=command.config_json,
            description=command.description,
            scope_json=command.scope_json,
            is_active=command.is_active,
            updated_by=operator.subject,
        )
        if created_res.is_err:
            return Result.fail(created_res.unwrap_err())
        candidate = created_res.unwrap()
        if await self._repo.get_by_key(candidate.policy_key) is not None:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_POLICY",
                    message=f"Policy with key '{candidate.policy_key}' already exists.",
                    remediation_hint="Choose a unique policy_key or update the existing policy.",
                )
            )
        audit_res = await self._ops.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=operator.subject,
                action=PlatformAuditAction.POLICY_CREATE.value,
                resource_type="policy",
                resource_id=candidate.id,
                reason=clean_reason,
                metadata={
                    **operator.audit_context_metadata(),
                    "policy_key": candidate.policy_key,
                    "policy_type": candidate.policy_type,
                    "version": str(candidate.version),
                },
            )
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        return await self._repo.save(candidate)


class UpdatePolicyUseCase:
    """Validate against the policy's registered schema, increment version, persist, and audit."""

    def __init__(
        self,
        *,
        policy_repo: PolicyRepositoryPort,
        policy_registry: PolicyTypeRegistry,
        ops_store: PlatformOpsStorePort,
    ) -> None:
        self._repo = policy_repo
        self._registry = policy_registry
        self._ops = ops_store

    async def execute(
        self,
        command: UpdatePolicyCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[Policy, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        existing = await self._repo.get_by_id(command.policy_id)
        if existing is None:
            existing = await self._repo.get_by_key(command.policy_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="POLICY_NOT_FOUND",
                    message=f"Policy '{command.policy_id}' was not found.",
                    remediation_hint="Verify the policy ID or key before updating.",
                )
            )
        next_name = None if isinstance(command.name, UnsetType) else command.name
        next_desc = None if isinstance(command.description, UnsetType) else command.description
        next_scope = None if isinstance(command.scope_json, UnsetType) else command.scope_json
        next_cfg = None if isinstance(command.config_json, UnsetType) else command.config_json
        next_active = None if isinstance(command.is_active, UnsetType) else command.is_active

        updated_res = self._registry.update_validated_policy(
            existing,
            name=next_name,
            description=next_desc,
            scope_json=next_scope,
            config_json=next_cfg,
            is_active=next_active,
            updated_by=operator.subject,
        )
        if updated_res.is_err:
            return Result.fail(updated_res.unwrap_err())
        candidate = updated_res.unwrap()
        if (
            candidate.name == existing.name
            and candidate.description == existing.description
            and candidate.scope_json == existing.scope_json
            and candidate.config_json == existing.config_json
            and candidate.is_active == existing.is_active
        ):
            return Result.ok(existing)

        audit_res = await self._ops.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=operator.subject,
                action=PlatformAuditAction.POLICY_UPDATE.value,
                resource_type="policy",
                resource_id=candidate.id,
                reason=clean_reason,
                metadata={
                    **operator.audit_context_metadata(),
                    "policy_key": candidate.policy_key,
                    "policy_type": candidate.policy_type,
                    "version": str(candidate.version),
                },
            )
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        return await self._repo.save(candidate)


class DeletePolicyUseCase:
    """Delete a named policy from the Platform Policy Registry with an audit trail."""

    def __init__(
        self,
        *,
        policy_repo: PolicyRepositoryPort,
        ops_store: PlatformOpsStorePort,
    ) -> None:
        self._repo = policy_repo
        self._ops = ops_store

    async def execute(
        self,
        command: DeletePolicyCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[DeletePolicyResultDTO, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        existing = await self._repo.get_by_id(command.policy_id)
        if existing is None:
            existing = await self._repo.get_by_key(command.policy_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="POLICY_NOT_FOUND",
                    message=f"Policy '{command.policy_id}' was not found.",
                    remediation_hint="Verify the policy ID or key before deleting.",
                )
            )
        audit_res = await self._ops.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=operator.subject,
                action=PlatformAuditAction.POLICY_DELETE.value,
                resource_type="policy",
                resource_id=existing.id,
                reason=clean_reason,
                metadata={
                    **operator.audit_context_metadata(),
                    "policy_key": existing.policy_key,
                    "policy_type": existing.policy_type,
                },
            )
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        del_res = await self._repo.delete(existing.id)
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        if not del_res.unwrap():
            return Result.fail(
                NotFoundError(
                    code="POLICY_NOT_FOUND",
                    message=f"Policy '{existing.id}' was already deleted.",
                    remediation_hint="Refresh the policy list before retrying.",
                )
            )
        return Result.ok(DeletePolicyResultDTO(deleted=True, policy_id=existing.id))
