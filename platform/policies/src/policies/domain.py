"""Pure domain models for the generic Policy Registry and IoC PolicyTypeRegistry."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Final

from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    JsonValue,
    NotFoundError,
    Result,
    ValidationError,
    generate_id,
)
from seedwork.validation import normalize_optional_utc

_POLICY_KEY_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9][a-z0-9_-]{1,62}$")
_POLICY_TYPE_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$")
MAX_POLICY_NAME_LEN: Final[int] = 160
MAX_POLICY_DESCRIPTION_LEN: Final[int] = 2000
MAX_POLICY_SCOPE_KEYS: Final[int] = 32
DEFAULT_POLICY_ACTOR: Final[str] = "SYSTEM"


class PolicyIdPrefix(StrEnum):
    """Canonical entity ID prefixes for platform policies."""

    POLICY = "ig_pol"


class PolicyFieldType(StrEnum):
    """Schema-driven UI and validation field types for registered policy types."""

    STRING = "STRING"
    INTEGER = "INTEGER"
    BOOLEAN = "BOOLEAN"
    TIME_HHMM = "TIME_HHMM"
    WEEKDAYS = "WEEKDAYS"
    TIME_RANGES = "TIME_RANGES"
    SELECT = "SELECT"


@dataclass(frozen=True)
class PolicyFieldOption:
    """Selectable option for SELECT-typed policy configuration fields."""

    value: str
    label: str


@dataclass(frozen=True)
class PolicyFieldSpec:
    """Declarative field specification powering dynamic policy UI forms."""

    key: str
    label: str
    field_type: PolicyFieldType
    section: str = "General"
    description: str = ""
    required: bool = True
    default_value: JsonValue = None
    min_value: int | None = None
    max_value: int | None = None
    placeholder: str = ""
    options: tuple[PolicyFieldOption, ...] = ()


PolicyConfigValidator = Callable[[JsonDict], Result[JsonDict, DomainError]]


@dataclass(frozen=True)
class PolicyTypeDescriptor:
    """Solution-registered policy schema & validator bound via Inversion of Control."""

    policy_type: str
    display_name: str
    description: str
    category: str
    default_config: JsonDict
    fields: tuple[PolicyFieldSpec, ...]
    validator: PolicyConfigValidator

    def __post_init__(self) -> None:
        if not _POLICY_TYPE_RE.match(self.policy_type.strip()):
            raise ValueError(
                f"PolicyTypeDescriptor.policy_type must be dotted lowercase "
                f"(e.g. 'domain.rule_name'), got '{self.policy_type}'."
            )
        if not self.display_name.strip():
            raise ValueError("PolicyTypeDescriptor.display_name must be non-empty.")


@dataclass(frozen=True)
class Policy:
    """Named, versioned, DB-persisted configuration policy of any registered policy_type."""

    id: str
    policy_key: str
    name: str
    policy_type: str
    description: str = ""
    scope_json: JsonDict = field(default_factory=dict)
    config_json: JsonDict = field(default_factory=dict)
    version: int = 1
    is_active: bool = True
    updated_by: str = DEFAULT_POLICY_ACTOR
    created_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))
    updated_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    @classmethod
    def create(
        cls,
        *,
        policy_key: str,
        name: str,
        policy_type: str,
        config_json: JsonDict,
        description: str = "",
        scope_json: JsonDict | None = None,
        is_active: bool = True,
        updated_by: str = DEFAULT_POLICY_ACTOR,
        now_utc: datetime | None = None,
        policy_id: str | None = None,
    ) -> Result[Policy, DomainError]:
        clean_key = policy_key.strip().lower()
        if not _POLICY_KEY_RE.match(clean_key):
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_KEY",
                    message=(
                        f"policy_key '{policy_key}' must be 2-63 lowercase chars "
                        "(a-z, 0-9, '_' or '-')."
                    ),
                    remediation_hint="Use a slug such as 'standard_rule_key'.",
                )
            )
        clean_name = name.strip()
        if not clean_name or len(clean_name) > MAX_POLICY_NAME_LEN:
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_NAME",
                    message=f"Policy name must be 1-{MAX_POLICY_NAME_LEN} non-whitespace characters.",
                    remediation_hint="Provide a concise, human-readable policy name.",
                )
            )
        clean_desc = description.strip()
        if len(clean_desc) > MAX_POLICY_DESCRIPTION_LEN:
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_DESCRIPTION",
                    message=f"Policy description must not exceed {MAX_POLICY_DESCRIPTION_LEN} characters.",
                    remediation_hint="Shorten the policy description.",
                )
            )
        clean_type = policy_type.strip().lower()
        if not _POLICY_TYPE_RE.match(clean_type):
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_TYPE",
                    message=f"policy_type '{policy_type}' must use dotted namespace format.",
                    remediation_hint="Select a registered policy type such as 'domain.rule_name'.",
                )
            )
        resolved_scope = dict(scope_json) if scope_json is not None else {}
        if len(resolved_scope) > MAX_POLICY_SCOPE_KEYS:
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_SCOPE",
                    message=f"Policy scope_json cannot exceed {MAX_POLICY_SCOPE_KEYS} keys.",
                    remediation_hint="Reduce the number of scope filter attributes.",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap() or datetime.now(UTC)
        resolved_id = (
            policy_id.strip() if policy_id and policy_id.strip() else None
        ) or generate_id(PolicyIdPrefix.POLICY)
        return Result.ok(
            cls(
                id=resolved_id,
                policy_key=clean_key,
                name=clean_name,
                policy_type=clean_type,
                description=clean_desc,
                scope_json=resolved_scope,
                config_json=dict(config_json),
                version=1,
                is_active=is_active,
                updated_by=updated_by.strip() or DEFAULT_POLICY_ACTOR,
                created_at_utc=ts,
                updated_at_utc=ts,
            )
        )

    def update(
        self,
        *,
        name: str | None = None,
        description: str | None = None,
        scope_json: JsonDict | None = None,
        config_json: JsonDict | None = None,
        is_active: bool | None = None,
        updated_by: str,
        now_utc: datetime | None = None,
    ) -> Result[Policy, DomainError]:
        next_name = self.name if name is None else name.strip()
        if not next_name or len(next_name) > MAX_POLICY_NAME_LEN:
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_NAME",
                    message=f"Policy name must be 1-{MAX_POLICY_NAME_LEN} non-whitespace characters.",
                    remediation_hint="Provide a non-blank display name within the length limit.",
                )
            )
        next_desc = self.description if description is None else description.strip()
        if len(next_desc) > MAX_POLICY_DESCRIPTION_LEN:
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_DESCRIPTION",
                    message=f"Policy description must not exceed {MAX_POLICY_DESCRIPTION_LEN} characters.",
                    remediation_hint="Shorten the policy description.",
                )
            )
        next_scope = self.scope_json if scope_json is None else dict(scope_json)
        if len(next_scope) > MAX_POLICY_SCOPE_KEYS:
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_SCOPE",
                    message=f"Policy scope_json cannot exceed {MAX_POLICY_SCOPE_KEYS} keys.",
                    remediation_hint="Reduce the number of scope filter attributes.",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap() or datetime.now(UTC)
        return Result.ok(
            replace(
                self,
                name=next_name,
                description=next_desc,
                scope_json=next_scope,
                config_json=self.config_json if config_json is None else dict(config_json),
                version=self.version + 1,
                is_active=self.is_active if is_active is None else is_active,
                updated_by=updated_by.strip() or DEFAULT_POLICY_ACTOR,
                updated_at_utc=ts,
            )
        )


class PolicyTypeRegistry:
    """Inversion-of-Control catalog of solution-registered policy schemas and validators."""

    def __init__(self, descriptors: Sequence[PolicyTypeDescriptor] = ()) -> None:
        self._descriptors: dict[str, PolicyTypeDescriptor] = {}
        for descriptor in descriptors:
            self.register(descriptor)

    def register(self, descriptor: PolicyTypeDescriptor) -> None:
        key = descriptor.policy_type.strip().lower()
        if key in self._descriptors:
            raise ValueError(f"Policy type '{key}' is already registered.")
        self._descriptors[key] = descriptor

    def get(self, policy_type: str) -> PolicyTypeDescriptor | None:
        return self._descriptors.get(policy_type.strip().lower())

    def list_types(self) -> tuple[PolicyTypeDescriptor, ...]:
        return tuple(sorted(self._descriptors.values(), key=lambda d: (d.category, d.display_name)))

    def validate_config(
        self, policy_type: str, config_json: JsonDict
    ) -> Result[JsonDict, DomainError]:
        descriptor = self.get(policy_type)
        if descriptor is None:
            return Result.fail(
                NotFoundError(
                    code="POLICY_TYPE_NOT_REGISTERED",
                    message=f"Policy type '{policy_type}' is not registered.",
                    remediation_hint="Select a policy_type registered in PolicyTypeRegistry.",
                )
            )
        if not isinstance(config_json, dict):
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_CONFIG",
                    message="Policy config_json must be a JSON object.",
                    remediation_hint="Provide a JSON object matching the policy type schema.",
                )
            )
        return descriptor.validator(config_json)

    def create_validated_policy(
        self,
        *,
        policy_key: str,
        name: str,
        policy_type: str,
        config_json: JsonDict,
        description: str = "",
        scope_json: JsonDict | None = None,
        is_active: bool = True,
        updated_by: str = DEFAULT_POLICY_ACTOR,
        now_utc: datetime | None = None,
        policy_id: str | None = None,
    ) -> Result[Policy, DomainError]:
        val_res = self.validate_config(policy_type, config_json)
        if val_res.is_err:
            return Result.fail(val_res.unwrap_err())
        return Policy.create(
            policy_key=policy_key,
            name=name,
            policy_type=policy_type,
            config_json=val_res.unwrap(),
            description=description,
            scope_json=scope_json,
            is_active=is_active,
            updated_by=updated_by,
            now_utc=now_utc,
            policy_id=policy_id,
        )

    def update_validated_policy(
        self,
        existing: Policy,
        *,
        name: str | None = None,
        description: str | None = None,
        scope_json: JsonDict | None = None,
        config_json: JsonDict | None = None,
        is_active: bool | None = None,
        updated_by: str,
        now_utc: datetime | None = None,
    ) -> Result[Policy, DomainError]:
        validated_cfg: JsonDict | None = None
        if config_json is not None:
            val_res = self.validate_config(existing.policy_type, config_json)
            if val_res.is_err:
                return Result.fail(val_res.unwrap_err())
            validated_cfg = val_res.unwrap()
        return existing.update(
            name=name,
            description=description,
            scope_json=scope_json,
            config_json=validated_cfg,
            is_active=is_active,
            updated_by=updated_by,
            now_utc=now_utc,
        )


def policy_key_immutable_error(existing: Policy, attempted_key: str) -> ConflictError:
    """Build standard conflict error when attempting to mutate an immutable policy_key."""
    return ConflictError(
        code="POLICY_KEY_IMMUTABLE",
        message=(
            f"Policy '{existing.id}' already uses policy_key '{existing.policy_key}' "
            f"and cannot be renamed to '{attempted_key}'."
        ),
        remediation_hint="Create a new policy for a distinct policy_key.",
    )
