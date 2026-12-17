"""FastAPI Router for the generic Platform Policy Registry & Policy Type Catalog."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field, field_validator

from api.application.policies import (
    CreatePolicyCommand,
    CreatePolicyUseCase,
    DeletePolicyCommand,
    DeletePolicyUseCase,
    GetPolicyUseCase,
    ListPoliciesQuery,
    ListPoliciesUseCase,
    ListPolicyTypesUseCase,
    UpdatePolicyCommand,
    UpdatePolicyUseCase,
)
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator
from api.routers.errors import raise_http_for_domain_error, require_ops_store
from authz import PlatformCapability
from policies import Policy, PolicyFieldSpec, PolicyTypeDescriptor
from seedwork import UNSET, JsonDict, JsonValue, TransientError

router = APIRouter(prefix="/api/v1/policies", tags=["policies"])


class PolicyFieldOptionSchema(BaseModel):
    value: str
    label: str


class PolicyFieldSpecResponse(BaseModel):
    key: str
    label: str
    field_type: str
    section: str
    description: str
    required: bool
    default_value: JsonValue = None
    min_value: int | None = None
    max_value: int | None = None
    placeholder: str
    options: list[PolicyFieldOptionSchema]


class PolicyTypeResponse(BaseModel):
    policy_type: str
    display_name: str
    description: str
    category: str
    default_config: JsonDict
    fields: list[PolicyFieldSpecResponse]


class PolicyTypeListResponse(BaseModel):
    items: list[PolicyTypeResponse]


class PolicyResponse(BaseModel):
    id: str
    policy_key: str
    name: str
    policy_type: str
    description: str
    scope_json: JsonDict
    config_json: JsonDict
    version: int
    is_active: bool
    updated_by: str
    created_at_utc: datetime
    updated_at_utc: datetime


class PolicyListResponse(BaseModel):
    items: list[PolicyResponse]


class CreatePolicyRequest(BaseModel):
    policy_key: str = Field(..., min_length=2, max_length=63)
    name: str = Field(..., min_length=1, max_length=160)
    policy_type: str = Field(..., min_length=3, max_length=96)
    description: str = Field(default="", max_length=2000)
    scope_json: JsonDict = Field(default_factory=dict)
    config_json: JsonDict = Field(default_factory=dict)
    is_active: bool = True
    reason: str = Field(..., min_length=5, max_length=500)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class UpdatePolicyRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=160)
    description: str | None = Field(default=None, max_length=2000)
    scope_json: JsonDict | None = None
    config_json: JsonDict | None = None
    is_active: bool | None = None
    reason: str = Field(..., min_length=5, max_length=500)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class DeletePolicyResponse(BaseModel):
    deleted: bool
    policy_id: str


def _field_to_response(spec: PolicyFieldSpec) -> PolicyFieldSpecResponse:
    return PolicyFieldSpecResponse(
        key=spec.key,
        label=spec.label,
        field_type=spec.field_type.value,
        section=spec.section,
        description=spec.description,
        required=spec.required,
        default_value=spec.default_value,
        min_value=spec.min_value,
        max_value=spec.max_value,
        placeholder=spec.placeholder,
        options=[PolicyFieldOptionSchema(value=o.value, label=o.label) for o in spec.options],
    )


def _descriptor_to_response(desc: PolicyTypeDescriptor) -> PolicyTypeResponse:
    return PolicyTypeResponse(
        policy_type=desc.policy_type,
        display_name=desc.display_name,
        description=desc.description,
        category=desc.category,
        default_config=dict(desc.default_config),
        fields=[_field_to_response(f) for f in desc.fields],
    )


def _policy_to_response(policy: Policy) -> PolicyResponse:
    return PolicyResponse(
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


@router.get("/types", response_model=PolicyTypeListResponse)
async def list_policy_types(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="policy")),
    ],
) -> PolicyTypeListResponse:
    runtime = get_api_runtime(request)
    if runtime.policy_registry is None:
        raise_http_for_domain_error(
            TransientError(
                code="POLICY_REGISTRY_UNAVAILABLE",
                message="Policy type registry is not configured on this API instance.",
                remediation_hint="Verify PolicyTypeRegistry initialization on API startup.",
            )
        )
    descriptors = ListPolicyTypesUseCase(policy_registry=runtime.policy_registry).execute()
    return PolicyTypeListResponse(items=[_descriptor_to_response(d) for d in descriptors])


@router.get("", response_model=PolicyListResponse)
async def list_policies(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="policy")),
    ],
    policy_type: Annotated[str | None, Query(max_length=96)] = None,
    active_only: Annotated[bool, Query()] = False,
) -> PolicyListResponse:
    runtime = get_api_runtime(request)
    if runtime.policy_repo is None:
        raise_http_for_domain_error(
            TransientError(
                code="POLICY_REPO_UNAVAILABLE",
                message="Policy repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    res = await ListPoliciesUseCase(policy_repo=runtime.policy_repo).execute(
        ListPoliciesQuery(policy_type=policy_type, active_only=active_only)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return PolicyListResponse(items=[_policy_to_response(p) for p in res.unwrap()])


@router.get("/{policy_id}", response_model=PolicyResponse)
async def get_policy(
    request: Request,
    policy_id: str,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="policy",
                resource_id_param="policy_id",
            )
        ),
    ],
) -> PolicyResponse:
    runtime = get_api_runtime(request)
    if runtime.policy_repo is None:
        raise_http_for_domain_error(
            TransientError(
                code="POLICY_REPO_UNAVAILABLE",
                message="Policy repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    res = await GetPolicyUseCase(policy_repo=runtime.policy_repo).execute(policy_id)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _policy_to_response(res.unwrap())


@router.post("", response_model=PolicyResponse, status_code=201)
async def create_policy(
    request: Request,
    body: CreatePolicyRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_OPERATOR, resource_type="policy")),
    ],
) -> PolicyResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    if runtime.policy_repo is None or runtime.policy_registry is None:
        raise_http_for_domain_error(
            TransientError(
                code="POLICY_REPO_UNAVAILABLE",
                message="Policy registry is not configured on this API instance.",
                remediation_hint="Verify PolicyRepositoryPort and PolicyTypeRegistry wiring.",
            )
        )
    res = await CreatePolicyUseCase(
        policy_repo=runtime.policy_repo,
        policy_registry=runtime.policy_registry,
        ops_store=ops_store,
    ).execute(
        CreatePolicyCommand(
            policy_key=body.policy_key,
            name=body.name,
            policy_type=body.policy_type,
            description=body.description,
            scope_json=body.scope_json,
            config_json=body.config_json,
            is_active=body.is_active,
            reason=body.reason,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _policy_to_response(res.unwrap())


@router.put("/{policy_id}", response_model=PolicyResponse)
async def update_policy(
    request: Request,
    policy_id: str,
    body: UpdatePolicyRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="policy",
                resource_id_param="policy_id",
            )
        ),
    ],
) -> PolicyResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    if runtime.policy_repo is None or runtime.policy_registry is None:
        raise_http_for_domain_error(
            TransientError(
                code="POLICY_REPO_UNAVAILABLE",
                message="Policy registry is not configured on this API instance.",
                remediation_hint="Verify PolicyRepositoryPort and PolicyTypeRegistry wiring.",
            )
        )
    fields_set = body.model_fields_set
    res = await UpdatePolicyUseCase(
        policy_repo=runtime.policy_repo,
        policy_registry=runtime.policy_registry,
        ops_store=ops_store,
    ).execute(
        UpdatePolicyCommand(
            policy_id=policy_id,
            name=body.name if ("name" in fields_set and body.name is not None) else UNSET,
            description=(
                body.description
                if ("description" in fields_set and body.description is not None)
                else UNSET
            ),
            scope_json=(
                body.scope_json
                if ("scope_json" in fields_set and body.scope_json is not None)
                else UNSET
            ),
            config_json=(
                body.config_json
                if ("config_json" in fields_set and body.config_json is not None)
                else UNSET
            ),
            is_active=(
                body.is_active
                if ("is_active" in fields_set and body.is_active is not None)
                else UNSET
            ),
            reason=body.reason,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _policy_to_response(res.unwrap())


@router.delete("/{policy_id}", response_model=DeletePolicyResponse)
async def delete_policy(
    request: Request,
    policy_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_REPLAY_ADMIN,
                resource_type="policy",
                resource_id_param="policy_id",
            )
        ),
    ],
    reason: Annotated[str, Query(min_length=5, max_length=500)],
) -> DeletePolicyResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    if runtime.policy_repo is None:
        raise_http_for_domain_error(
            TransientError(
                code="POLICY_REPO_UNAVAILABLE",
                message="Policy repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    res = await DeletePolicyUseCase(
        policy_repo=runtime.policy_repo,
        ops_store=ops_store,
    ).execute(
        DeletePolicyCommand(policy_id=policy_id, reason=reason),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return DeletePolicyResponse(deleted=dto.deleted, policy_id=dto.policy_id)
