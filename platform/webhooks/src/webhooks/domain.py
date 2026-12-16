"""Pure domain models for Unified Inbound Webhook Endpoints & Multiplexed Event Routes."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Final

from seedwork import (
    UNSET,
    DomainError,
    JsonDict,
    Result,
    UnsetType,
    ValidationError,
    generate_id,
    normalize_optional_utc,
)

_ENDPOINT_SLUG_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9][a-z0-9_-]{1,62}$")
_SAFE_SECRET_REF_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._:/-]{1,256}$")
_EVENT_PATTERN_RE: Final[re.Pattern[str]] = re.compile(r"^(\*|[A-Za-z0-9][A-Za-z0-9._:/-]{0,127})$")
_CORRELATION_KEY_PATH_RE: Final[re.Pattern[str]] = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$"
)

HEADER_EVENT_CANDIDATES: Final[tuple[str, ...]] = (
    "x-event-type",
    "x-action",
    "x-command",
    "ce-type",
)

BODY_EVENT_CANDIDATES: Final[tuple[str, ...]] = (
    "event_type",
    "action",
    "type",
    "command",
    "msg_type",
)

QUERY_EVENT_CANDIDATES: Final[tuple[str, ...]] = (
    "event",
    "action",
    "event_type",
    "type",
)


class WebhookIdPrefix(StrEnum):
    """Canonical entity ID prefixes for webhook endpoints and event routes."""

    WEBHOOK_ENDPOINT = "ig_whk"
    WEBHOOK_EVENT_ROUTE = "ig_whr"


class VerificationStrategy(StrEnum):
    """Perimeter cryptographic verification strategy for inbound webhook endpoints."""

    HMAC_SHA256 = "HMAC_SHA256"
    BEARER_TOKEN = "BEARER_TOKEN"
    SHARED_HEADER_SECRET = "SHARED_HEADER_SECRET"
    MUTUAL_TLS = "MUTUAL_TLS"


class PayloadSemantic(StrEnum):
    """Semantic classification routing inbound ingress traffic to DATA sync vs COMMAND orchestration."""

    DATA = "DATA"
    COMMAND = "COMMAND"


class WebhookDispatchMode(StrEnum):
    """Target execution mode for a matched inbound webhook or stream event route."""

    SYNC_ENTITY = "SYNC_ENTITY"
    START_WORKFLOW = "START_WORKFLOW"
    SIGNAL_WORKFLOW = "SIGNAL_WORKFLOW"


_MAX_MTLS_SUBJECT_LEN: Final[int] = 512

_STRATEGIES_REQUIRING_SECRET_REF: Final[frozenset[VerificationStrategy]] = frozenset(
    {
        VerificationStrategy.HMAC_SHA256,
        VerificationStrategy.BEARER_TOKEN,
        VerificationStrategy.SHARED_HEADER_SECRET,
    }
)


def _validate_mtls_subject(raw_subject: str | None) -> Result[str | None, DomainError]:
    if raw_subject is None or not raw_subject.strip():
        return Result.ok(None)
    cleaned = raw_subject.strip()
    if len(cleaned) > _MAX_MTLS_SUBJECT_LEN or any(ch in cleaned for ch in ("\r", "\n", "\x00")):
        return Result.fail(
            ValidationError(
                code="INVALID_MTLS_SUBJECT",
                message="allowed_mtls_subject must be <= 512 chars and free of control characters.",
                remediation_hint="Provide the expected client certificate subject DN (e.g. 'CN=partner.internal').",
            )
        )
    return Result.ok(cleaned)


def _validate_secret_ref(
    raw_ref: str | None,
    *,
    field_name: str,
) -> Result[str | None, DomainError]:
    if raw_ref is None or not raw_ref.strip():
        return Result.ok(None)
    cleaned = raw_ref.strip()
    if not _SAFE_SECRET_REF_RE.match(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_SECRET_REF",
                message=f"{field_name} must be a logical secret_store key reference.",
                remediation_hint="Provide a clean secret key name (e.g. 'partner_webhook_hmac').",
            )
        )
    return Result.ok(cleaned)


def resolve_event_discriminator(
    *,
    headers: Mapping[str, str],
    parsed_body: JsonDict | None,
    query_params: Mapping[str, str],
) -> str | None:
    """Resolve an inbound event name via 3-tier hierarchy: Header -> JSON Body -> Query Param."""
    normalized_headers = {k.lower(): v for k, v in headers.items()}
    for header_key in HEADER_EVENT_CANDIDATES:
        header_val = normalized_headers.get(header_key)
        if header_val and header_val.strip():
            return header_val.strip()

    if isinstance(parsed_body, dict):
        for body_key in BODY_EVENT_CANDIDATES:
            body_val = parsed_body.get(body_key)
            if isinstance(body_val, str) and body_val.strip():
                return body_val.strip()

    normalized_query = {k.lower(): v for k, v in query_params.items()}
    for query_key in QUERY_EVENT_CANDIDATES:
        query_val = normalized_query.get(query_key)
        if query_val and query_val.strip():
            return query_val.strip()

    return None


@dataclass(frozen=True)
class WebhookEventRoute:
    """Multiplexed inbound route mapping an event pattern to DATA sync or COMMAND execution."""

    id: str
    endpoint_id: str
    event_pattern: str
    payload_semantic: PayloadSemantic
    dispatch_mode: WebhookDispatchMode
    target_ref: str
    correlation_key_path: str | None = None
    priority: int = 100
    is_active: bool = True
    created_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    @classmethod
    def create(
        cls,
        *,
        endpoint_id: str,
        event_pattern: str,
        payload_semantic: PayloadSemantic,
        dispatch_mode: WebhookDispatchMode,
        target_ref: str,
        correlation_key_path: str | None = None,
        priority: int = 100,
        is_active: bool = True,
        now_utc: datetime | None = None,
        route_id: str | None = None,
    ) -> Result[WebhookEventRoute, DomainError]:
        clean_ep = endpoint_id.strip()
        clean_pattern = event_pattern.strip().lower()
        clean_target = target_ref.strip()
        if not clean_ep or not clean_target:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_ROUTE",
                    message="endpoint_id and target_ref must be non-empty.",
                    remediation_hint="Provide valid endpoint_id and target_ref for this route.",
                )
            )
        if not _EVENT_PATTERN_RE.match(clean_pattern):
            return Result.fail(
                ValidationError(
                    code="INVALID_EVENT_PATTERN",
                    message=f"Invalid event_pattern '{event_pattern}'.",
                    remediation_hint="Use '*' or a safe event name such as 'record.updated'.",
                )
            )
        if payload_semantic is PayloadSemantic.DATA and (
            dispatch_mode is not WebhookDispatchMode.SYNC_ENTITY
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_DATA_ROUTE_DISPATCH",
                    message="DATA payload_semantic routes must use SYNC_ENTITY dispatch_mode.",
                    remediation_hint="Use dispatch_mode='SYNC_ENTITY' for DATA routes, or payload_semantic='COMMAND' for workflow routes.",
                )
            )
        if payload_semantic is PayloadSemantic.COMMAND and (
            dispatch_mode is WebhookDispatchMode.SYNC_ENTITY
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_COMMAND_ROUTE_DISPATCH",
                    message="COMMAND payload_semantic routes must use START_WORKFLOW or SIGNAL_WORKFLOW.",
                    remediation_hint="Select START_WORKFLOW or SIGNAL_WORKFLOW for COMMAND routes.",
                )
            )
        clean_corr = (
            correlation_key_path.strip()
            if correlation_key_path and correlation_key_path.strip()
            else None
        )
        if dispatch_mode is WebhookDispatchMode.SIGNAL_WORKFLOW:
            if clean_corr is None or not _CORRELATION_KEY_PATH_RE.match(clean_corr):
                return Result.fail(
                    ValidationError(
                        code="INVALID_CORRELATION_KEY_PATH",
                        message="SIGNAL_WORKFLOW routes require a valid dotted correlation_key_path (e.g. 'command_id').",
                        remediation_hint="Specify the JSON field path carrying the correlation identifier.",
                    )
                )
        elif clean_corr is not None and not _CORRELATION_KEY_PATH_RE.match(clean_corr):
            return Result.fail(
                ValidationError(
                    code="INVALID_CORRELATION_KEY_PATH",
                    message=f"Invalid correlation_key_path '{correlation_key_path}'.",
                    remediation_hint="Use dotted identifier syntax such as 'command_id' or 'data.account_number'.",
                )
            )
        if isinstance(priority, bool) or priority < 0 or priority > 10_000:
            return Result.fail(
                ValidationError(
                    code="INVALID_ROUTE_PRIORITY",
                    message=f"Route priority must be between 0 and 10000, got {priority}.",
                    remediation_hint="Set a non-negative integer priority (lower evaluates first).",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap()
        resolved_id = (route_id.strip() if route_id and route_id.strip() else None) or generate_id(
            WebhookIdPrefix.WEBHOOK_EVENT_ROUTE
        )
        return Result.ok(
            cls(
                id=resolved_id,
                endpoint_id=clean_ep,
                event_pattern=clean_pattern,
                payload_semantic=payload_semantic,
                dispatch_mode=dispatch_mode,
                target_ref=clean_target,
                correlation_key_path=clean_corr,
                priority=priority,
                is_active=is_active,
                created_at_utc=ts,
            )
        )

    def matches(self, event_name: str | None) -> bool:
        """Return True when this route matches the resolved inbound event discriminator."""
        if not self.is_active:
            return False
        if self.event_pattern == "*":
            return True
        if event_name is None:
            return False
        return self.event_pattern.lower() == event_name.strip().lower()


@dataclass(frozen=True)
class WebhookEndpoint:
    """Provisioned passive inbound webhook gateway endpoint with multiplexed event routes."""

    id: str
    endpoint_slug: str
    name: str
    description: str = ""
    verification_strategy: VerificationStrategy = VerificationStrategy.HMAC_SHA256
    primary_secret_ref: str | None = None
    secondary_secret_ref: str | None = None
    allowed_mtls_subject: str | None = None
    secret_rotated_at_utc: datetime | None = None
    bound_connection_id: str | None = None
    is_active: bool = True
    event_routes: tuple[WebhookEventRoute, ...] = ()
    created_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))
    updated_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    @property
    def ingress_path(self) -> str:
        """Canonical clean domain-agnostic HTTP ingress path."""
        return f"/api/v1/ingress/{self.endpoint_slug}"

    @classmethod
    def create(
        cls,
        *,
        endpoint_slug: str,
        name: str,
        verification_strategy: VerificationStrategy = VerificationStrategy.HMAC_SHA256,
        primary_secret_ref: str | None = None,
        allowed_mtls_subject: str | None = None,
        description: str = "",
        bound_connection_id: str | None = None,
        is_active: bool = True,
        now_utc: datetime | None = None,
        endpoint_id: str | None = None,
    ) -> Result[WebhookEndpoint, DomainError]:
        clean_slug = endpoint_slug.strip().lower()
        if not _ENDPOINT_SLUG_RE.match(clean_slug):
            return Result.fail(
                ValidationError(
                    code="INVALID_ENDPOINT_SLUG",
                    message=(
                        f"Webhook endpoint_slug '{endpoint_slug}' must be 2-63 lowercase "
                        "alphanumeric characters, hyphens, or underscores."
                    ),
                    remediation_hint="Use a clean slug such as 'partner-gateway' or 'erp-ingress'.",
                )
            )
        clean_name = name.strip()
        if not clean_name:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_ENDPOINT",
                    message="Webhook endpoint name must be non-empty.",
                    remediation_hint="Provide a human-readable display name for this endpoint.",
                )
            )
        secret_res = _validate_secret_ref(primary_secret_ref, field_name="primary_secret_ref")
        if secret_res.is_err:
            return Result.fail(secret_res.unwrap_err())
        clean_secret = secret_res.unwrap()
        mtls_res = _validate_mtls_subject(allowed_mtls_subject)
        if mtls_res.is_err:
            return Result.fail(mtls_res.unwrap_err())
        clean_mtls_subject = mtls_res.unwrap()
        if verification_strategy in _STRATEGIES_REQUIRING_SECRET_REF and clean_secret is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_WEBHOOK_SECRET_REF",
                    message=(
                        f"verification_strategy '{verification_strategy.value}' requires a "
                        "non-empty primary_secret_ref."
                    ),
                    remediation_hint="Provide a secret_store key name in primary_secret_ref.",
                )
            )
        if verification_strategy is VerificationStrategy.MUTUAL_TLS and clean_mtls_subject is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_MTLS_SUBJECT",
                    message="verification_strategy 'MUTUAL_TLS' requires a non-empty allowed_mtls_subject.",
                    remediation_hint="Configure the expected client certificate subject DN allowlist.",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap()
        resolved_id = (
            endpoint_id.strip() if endpoint_id and endpoint_id.strip() else None
        ) or generate_id(WebhookIdPrefix.WEBHOOK_ENDPOINT)
        clean_bound = (
            bound_connection_id.strip()
            if bound_connection_id and bound_connection_id.strip()
            else None
        )
        return Result.ok(
            cls(
                id=resolved_id,
                endpoint_slug=clean_slug,
                name=clean_name,
                description=description.strip(),
                verification_strategy=verification_strategy,
                primary_secret_ref=(
                    clean_secret
                    if verification_strategy in _STRATEGIES_REQUIRING_SECRET_REF
                    else None
                ),
                allowed_mtls_subject=(
                    clean_mtls_subject
                    if verification_strategy is VerificationStrategy.MUTUAL_TLS
                    else None
                ),
                bound_connection_id=clean_bound,
                is_active=is_active,
                event_routes=(),
                created_at_utc=ts,
                updated_at_utc=ts,
            )
        )

    def match_route(self, event_name: str | None) -> WebhookEventRoute | None:
        if not self.is_active:
            return None
        active_routes = sorted(
            (r for r in self.event_routes if r.is_active),
            key=lambda r: (1 if r.event_pattern == "*" else 0, r.priority, r.id),
        )
        for route in active_routes:
            if route.matches(event_name):
                return route
        return None

    def rotate_secret(
        self,
        new_primary_secret_ref: str,
        *,
        now_utc: datetime | None = None,
    ) -> Result[WebhookEndpoint, DomainError]:
        if self.verification_strategy not in _STRATEGIES_REQUIRING_SECRET_REF:
            return Result.fail(
                ValidationError(
                    code="SECRET_ROTATION_NOT_SUPPORTED",
                    message=(
                        f"Secret rotation is not supported for verification_strategy "
                        f"'{self.verification_strategy.value}'."
                    ),
                    remediation_hint="Rotate mTLS client certificates via allowed_mtls_subject update.",
                )
            )
        secret_res = _validate_secret_ref(
            new_primary_secret_ref,
            field_name="new_primary_secret_ref",
        )
        if secret_res.is_err:
            return Result.fail(secret_res.unwrap_err())
        clean_new = secret_res.unwrap()
        if clean_new is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_WEBHOOK_SECRET_REF",
                    message="new_primary_secret_ref must be non-empty when rotating secrets.",
                    remediation_hint="Provide the new secret_store key name.",
                )
            )
        if clean_new == self.primary_secret_ref:
            return Result.fail(
                ValidationError(
                    code="UNCHANGED_SECRET_REF",
                    message="new_primary_secret_ref must differ from the active primary_secret_ref.",
                    remediation_hint="Provision a new secret key before rotating.",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap()
        return Result.ok(
            replace(
                self,
                secondary_secret_ref=self.primary_secret_ref,
                primary_secret_ref=clean_new,
                secret_rotated_at_utc=ts,
                updated_at_utc=ts,
            )
        )

    def with_updates(
        self,
        *,
        name: str | None = None,
        description: str | None = None,
        verification_strategy: VerificationStrategy | None = None,
        primary_secret_ref: str | UnsetType | None = UNSET,
        allowed_mtls_subject: str | UnsetType | None = UNSET,
        bound_connection_id: str | UnsetType | None = UNSET,
        is_active: bool | None = None,
        now_utc: datetime | None = None,
    ) -> Result[WebhookEndpoint, DomainError]:
        next_name = self.name if name is None else name.strip()
        if not next_name:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_ENDPOINT",
                    message="Webhook endpoint name must be non-empty.",
                    remediation_hint="Provide a non-blank display name.",
                )
            )
        next_strategy = verification_strategy or self.verification_strategy
        raw_secret = (
            self.primary_secret_ref
            if isinstance(primary_secret_ref, UnsetType)
            else primary_secret_ref
        )
        secret_res = _validate_secret_ref(raw_secret, field_name="primary_secret_ref")
        if secret_res.is_err:
            return Result.fail(secret_res.unwrap_err())
        clean_secret = secret_res.unwrap()
        raw_mtls = (
            self.allowed_mtls_subject
            if isinstance(allowed_mtls_subject, UnsetType)
            else allowed_mtls_subject
        )
        mtls_res = _validate_mtls_subject(raw_mtls)
        if mtls_res.is_err:
            return Result.fail(mtls_res.unwrap_err())
        clean_mtls_subject = mtls_res.unwrap()
        if next_strategy in _STRATEGIES_REQUIRING_SECRET_REF and clean_secret is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_WEBHOOK_SECRET_REF",
                    message=(
                        f"verification_strategy '{next_strategy.value}' requires a "
                        "non-empty primary_secret_ref."
                    ),
                    remediation_hint="Provide a secret_store key name in primary_secret_ref.",
                )
            )
        if next_strategy is VerificationStrategy.MUTUAL_TLS and clean_mtls_subject is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_MTLS_SUBJECT",
                    message="verification_strategy 'MUTUAL_TLS' requires a non-empty allowed_mtls_subject.",
                    remediation_hint="Configure the expected client certificate subject DN allowlist.",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap()
        if isinstance(bound_connection_id, UnsetType):
            next_bound = self.bound_connection_id
        else:
            next_bound = (
                bound_connection_id.strip()
                if bound_connection_id is not None and bound_connection_id.strip()
                else None
            )
        next_secondary = self.secondary_secret_ref
        next_rotated_at = self.secret_rotated_at_utc
        if next_strategy is VerificationStrategy.MUTUAL_TLS:
            clean_secret = None
            next_secondary = None
            next_rotated_at = None
        else:
            clean_mtls_subject = None
            if (
                not isinstance(primary_secret_ref, UnsetType)
                and clean_secret != self.primary_secret_ref
            ):
                next_secondary = None
                next_rotated_at = None
        return Result.ok(
            replace(
                self,
                name=next_name,
                description=self.description if description is None else description.strip(),
                verification_strategy=next_strategy,
                primary_secret_ref=clean_secret,
                secondary_secret_ref=next_secondary,
                secret_rotated_at_utc=next_rotated_at,
                allowed_mtls_subject=clean_mtls_subject,
                bound_connection_id=next_bound,
                is_active=self.is_active if is_active is None else is_active,
                updated_at_utc=ts,
            )
        )
