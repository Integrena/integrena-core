"""Orthogonal LoadProfile x HealthProfile operating modes and declarative component presets."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from urllib.parse import urlparse

from seedwork import DomainError, JsonDict, Result, ValidationError
from simulators.common.chaos import ChaosPolicy
from simulators.common.payload_spec import ErrorInjectionProfile

MIN_EVENTS_PER_MINUTE = 0
MAX_EVENTS_PER_MINUTE = 500_000
MIN_BATCH_SIZE = 1
MAX_BATCH_SIZE = 10_000
MIN_PAGE_SIZE = 1
MAX_PAGE_SIZE = 1_000
MAX_AUTH_EXPIRE_EVERY_N = 10_000


class UtilityComponentKind(StrEnum):
    """Canonical category of an external utility system simulated independently."""

    HES = "HES"
    CIS = "CIS"
    GIS = "GIS"
    EAM = "EAM"
    MDM = "MDM"
    OMS = "OMS"


class LoadProfile(StrEnum):
    """Orthogonal load intensity profile controlling proactive traffic volume."""

    PAUSED = "PAUSED"
    NORMAL = "NORMAL"
    PEAK = "PEAK"
    CRITICAL = "CRITICAL"


class HealthProfile(StrEnum):
    """Orthogonal health profile controlling transport chaos, auth expiry, and dirty payloads."""

    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    FAULTED = "FAULTED"


class ComponentPreset(StrEnum):
    """Convenience shorthands expanding deterministically to (LoadProfile, HealthProfile)."""

    PAUSED = "PAUSED"
    NORMAL = "NORMAL"
    PEAK = "PEAK"
    CRITICAL = "CRITICAL"
    DEGRADED = "DEGRADED"
    CRITICAL_DEGRADED = "CRITICAL_DEGRADED"
    FAULTED = "FAULTED"


_PRESET_MAP: dict[ComponentPreset, tuple[LoadProfile, HealthProfile]] = {
    ComponentPreset.PAUSED: (LoadProfile.PAUSED, HealthProfile.HEALTHY),
    ComponentPreset.NORMAL: (LoadProfile.NORMAL, HealthProfile.HEALTHY),
    ComponentPreset.PEAK: (LoadProfile.PEAK, HealthProfile.HEALTHY),
    ComponentPreset.CRITICAL: (LoadProfile.CRITICAL, HealthProfile.HEALTHY),
    ComponentPreset.DEGRADED: (LoadProfile.NORMAL, HealthProfile.DEGRADED),
    ComponentPreset.CRITICAL_DEGRADED: (LoadProfile.CRITICAL, HealthProfile.DEGRADED),
    ComponentPreset.FAULTED: (LoadProfile.NORMAL, HealthProfile.FAULTED),
}


def expand_preset(preset: ComponentPreset) -> tuple[LoadProfile, HealthProfile]:
    """Expand a shorthand preset into its exact orthogonal (LoadProfile, HealthProfile) pair."""
    return _PRESET_MAP[preset]


@dataclass(frozen=True)
class _LoadDefaults:
    events_per_minute: int
    batch_size: int
    page_size: int


_LOAD_DEFAULTS: dict[tuple[UtilityComponentKind, LoadProfile], _LoadDefaults] = {
    (UtilityComponentKind.HES, LoadProfile.PAUSED): _LoadDefaults(0, 10, 50),
    (UtilityComponentKind.HES, LoadProfile.NORMAL): _LoadDefaults(12, 10, 50),
    (UtilityComponentKind.HES, LoadProfile.PEAK): _LoadDefaults(120, 50, 100),
    (UtilityComponentKind.HES, LoadProfile.CRITICAL): _LoadDefaults(600, 200, 100),
    (UtilityComponentKind.CIS, LoadProfile.PAUSED): _LoadDefaults(0, 5, 25),
    (UtilityComponentKind.CIS, LoadProfile.NORMAL): _LoadDefaults(6, 5, 25),
    (UtilityComponentKind.CIS, LoadProfile.PEAK): _LoadDefaults(60, 25, 50),
    (UtilityComponentKind.CIS, LoadProfile.CRITICAL): _LoadDefaults(180, 50, 100),
    (UtilityComponentKind.GIS, LoadProfile.PAUSED): _LoadDefaults(0, 5, 25),
    (UtilityComponentKind.GIS, LoadProfile.NORMAL): _LoadDefaults(4, 5, 25),
    (UtilityComponentKind.GIS, LoadProfile.PEAK): _LoadDefaults(40, 20, 50),
    (UtilityComponentKind.GIS, LoadProfile.CRITICAL): _LoadDefaults(120, 40, 100),
    (UtilityComponentKind.EAM, LoadProfile.PAUSED): _LoadDefaults(0, 5, 25),
    (UtilityComponentKind.EAM, LoadProfile.NORMAL): _LoadDefaults(6, 5, 25),
    (UtilityComponentKind.EAM, LoadProfile.PEAK): _LoadDefaults(60, 20, 50),
    (UtilityComponentKind.EAM, LoadProfile.CRITICAL): _LoadDefaults(180, 50, 100),
    (UtilityComponentKind.MDM, LoadProfile.PAUSED): _LoadDefaults(0, 10, 25),
    (UtilityComponentKind.MDM, LoadProfile.NORMAL): _LoadDefaults(2, 20, 25),
    (UtilityComponentKind.MDM, LoadProfile.PEAK): _LoadDefaults(12, 50, 50),
    (UtilityComponentKind.MDM, LoadProfile.CRITICAL): _LoadDefaults(30, 100, 100),
    (UtilityComponentKind.OMS, LoadProfile.PAUSED): _LoadDefaults(0, 10, 25),
    (UtilityComponentKind.OMS, LoadProfile.NORMAL): _LoadDefaults(0, 25, 25),
    (UtilityComponentKind.OMS, LoadProfile.PEAK): _LoadDefaults(0, 100, 50),
    (UtilityComponentKind.OMS, LoadProfile.CRITICAL): _LoadDefaults(0, 250, 100),
}


def _validate_int_bounds(
    name: str,
    value: int,
    *,
    min_value: int,
    max_value: int,
) -> Result[int, DomainError]:
    if isinstance(value, bool) or value < min_value or value > max_value:
        return Result.fail(
            ValidationError(
                code="INVALID_SIMULATOR_PROFILE",
                message=f"Field '{name}' must be an integer in [{min_value}, {max_value}], got {value!r}.",
                remediation_hint=f"Provide an integer between {min_value} and {max_value} for '{name}'.",
            )
        )
    return Result.ok(value)


def _validate_webhook_url(raw_url: str) -> Result[str, DomainError]:
    cleaned = raw_url.strip()
    if not cleaned:
        return Result.fail(
            ValidationError(
                code="INVALID_WEBHOOK_URL",
                message="target_webhook_url must be a non-empty http(s) URL string when provided.",
                remediation_hint="Provide an http(s):// webhook target URL or omit target_webhook_url.",
            )
        )
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() not in ("http", "https") or not parsed.netloc:
        return Result.fail(
            ValidationError(
                code="INVALID_WEBHOOK_URL",
                message=f"target_webhook_url must use http or https with a valid host, got '{cleaned}'.",
                remediation_hint="Provide a full URL such as 'http://127.0.0.1:8000/api/v1/ingress/sap-isu'.",
            )
        )
    return Result.ok(cleaned)


@dataclass(frozen=True)
class ComponentProfile:
    """Resolved immutable operating profile for a single utility component simulator."""

    load_profile: LoadProfile = LoadProfile.NORMAL
    health_profile: HealthProfile = HealthProfile.HEALTHY
    events_per_minute: int = 12
    batch_size: int = 10
    page_size: int = 25
    chaos_policy: ChaosPolicy = field(default_factory=ChaosPolicy)
    error_injection: ErrorInjectionProfile = field(default_factory=ErrorInjectionProfile)
    auth_expire_every_n: int = 0

    def __post_init__(self) -> None:
        for name, val, lo, hi in (
            (
                "events_per_minute",
                self.events_per_minute,
                MIN_EVENTS_PER_MINUTE,
                MAX_EVENTS_PER_MINUTE,
            ),
            ("batch_size", self.batch_size, MIN_BATCH_SIZE, MAX_BATCH_SIZE),
            ("page_size", self.page_size, MIN_PAGE_SIZE, MAX_PAGE_SIZE),
            ("auth_expire_every_n", self.auth_expire_every_n, 0, MAX_AUTH_EXPIRE_EVERY_N),
        ):
            res = _validate_int_bounds(name, val, min_value=lo, max_value=hi)
            if res.is_err:
                raise ValueError(res.unwrap_err().message)


def resolve_default_profile(
    kind: UtilityComponentKind,
    load: LoadProfile,
    health: HealthProfile,
    *,
    seed: int = 42,
) -> ComponentProfile:
    """Resolve the declarative default ComponentProfile for (kind, load, health)."""
    defaults = _LOAD_DEFAULTS[(kind, load)]
    if health is HealthProfile.HEALTHY:
        chaos = ChaosPolicy(seed=seed)
        err_inj = ErrorInjectionProfile()
        auth_expire = 0
    elif health is HealthProfile.DEGRADED:
        chaos = ChaosPolicy(
            seed=seed,
            rate_limit_probability=0.10,
            unavailable_probability=0.15,
            malformed_body_probability=0.05,
            retry_after_seconds=2,
        )
        err_inj = (
            ErrorInjectionProfile(
                corrupt_rows=2,
                unknown_meter_rows=2,
                negative_non_solar_rows=1,
            )
            if kind is UtilityComponentKind.HES
            else ErrorInjectionProfile()
        )
        auth_expire = (
            3
            if kind
            in (UtilityComponentKind.CIS, UtilityComponentKind.GIS, UtilityComponentKind.EAM)
            else 0
        )
    else:
        chaos = ChaosPolicy(
            seed=seed,
            unavailable_probability=1.0,
            retry_after_seconds=5,
        )
        err_inj = (
            ErrorInjectionProfile(corrupt_rows=5, unknown_meter_rows=5)
            if kind is UtilityComponentKind.HES
            else ErrorInjectionProfile()
        )
        auth_expire = 0

    return ComponentProfile(
        load_profile=load,
        health_profile=health,
        events_per_minute=defaults.events_per_minute,
        batch_size=defaults.batch_size,
        page_size=defaults.page_size,
        chaos_policy=chaos,
        error_injection=err_inj,
        auth_expire_every_n=auth_expire,
    )


@dataclass(frozen=True)
class ComponentModeUpdate:
    """Validated live-reconfiguration command for one utility component simulator."""

    load_profile: LoadProfile | None = None
    health_profile: HealthProfile | None = None
    preset: ComponentPreset | None = None
    events_per_minute: int | None = None
    batch_size: int | None = None
    page_size: int | None = None
    auth_expire_every_n: int | None = None
    chaos_policy: ChaosPolicy | None = None
    target_webhook_url: str | None = None
    webhook_secret: str | None = field(default=None, repr=False)

    def resolve_modes(
        self,
        *,
        current_load: LoadProfile,
        current_health: HealthProfile,
    ) -> Result[tuple[LoadProfile, HealthProfile], DomainError]:
        """Resolve effective (LoadProfile, HealthProfile) validating optional overrides."""
        if self.events_per_minute is not None:
            res = _validate_int_bounds(
                "events_per_minute",
                self.events_per_minute,
                min_value=MIN_EVENTS_PER_MINUTE,
                max_value=MAX_EVENTS_PER_MINUTE,
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
        if self.batch_size is not None:
            res = _validate_int_bounds(
                "batch_size",
                self.batch_size,
                min_value=MIN_BATCH_SIZE,
                max_value=MAX_BATCH_SIZE,
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
        if self.page_size is not None:
            res = _validate_int_bounds(
                "page_size",
                self.page_size,
                min_value=MIN_PAGE_SIZE,
                max_value=MAX_PAGE_SIZE,
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
        if self.auth_expire_every_n is not None:
            res = _validate_int_bounds(
                "auth_expire_every_n",
                self.auth_expire_every_n,
                min_value=0,
                max_value=MAX_AUTH_EXPIRE_EVERY_N,
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
        if self.target_webhook_url is not None:
            url_res = _validate_webhook_url(self.target_webhook_url)
            if url_res.is_err:
                return Result.fail(url_res.unwrap_err())
        if self.webhook_secret is not None and not self.webhook_secret.strip():
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_SECRET",
                    message="webhook_secret must be a non-empty string when provided.",
                    remediation_hint="Provide a non-empty HMAC signing secret or omit webhook_secret.",
                )
            )

        base_load = current_load
        base_health = current_health
        if self.preset is not None:
            base_load, base_health = expand_preset(self.preset)
        effective_load = self.load_profile if self.load_profile is not None else base_load
        effective_health = self.health_profile if self.health_profile is not None else base_health
        return Result.ok((effective_load, effective_health))


def resolve_updated_profile(
    kind: UtilityComponentKind,
    current: ComponentProfile,
    update: ComponentModeUpdate,
    *,
    seed: int,
) -> Result[tuple[ComponentProfile, bool], DomainError]:
    """Resolve an updated ComponentProfile preserving orthogonal custom overrides.

    Returns ``(new_profile, health_or_chaos_changed)`` so callers only reset ``ChaosEngine``
    when health or chaos policy actually changed, preventing state clobbering across orthogonal
    ``LoadProfile`` vs ``HealthProfile`` edits.
    """
    mode_res = update.resolve_modes(
        current_load=current.load_profile,
        current_health=current.health_profile,
    )
    if mode_res.is_err:
        return Result.fail(mode_res.unwrap_err())
    new_load, new_health = mode_res.unwrap()

    load_changed = update.preset is not None or (
        update.load_profile is not None and update.load_profile is not current.load_profile
    )
    health_changed = update.preset is not None or (
        update.health_profile is not None and update.health_profile is not current.health_profile
    )
    defaults = resolve_default_profile(kind, new_load, new_health, seed=seed)

    epm = (
        update.events_per_minute
        if update.events_per_minute is not None
        else (defaults.events_per_minute if load_changed else current.events_per_minute)
    )
    batch_size = (
        update.batch_size
        if update.batch_size is not None
        else (defaults.batch_size if load_changed else current.batch_size)
    )
    page_size = (
        update.page_size
        if update.page_size is not None
        else (defaults.page_size if load_changed else current.page_size)
    )
    chaos = (
        update.chaos_policy
        if update.chaos_policy is not None
        else (defaults.chaos_policy if health_changed else current.chaos_policy)
    )
    err_inj = defaults.error_injection if health_changed else current.error_injection
    auth_expire = (
        update.auth_expire_every_n
        if update.auth_expire_every_n is not None
        else (defaults.auth_expire_every_n if health_changed else current.auth_expire_every_n)
    )
    chaos_changed = health_changed or update.chaos_policy is not None

    return Result.ok(
        (
            ComponentProfile(
                load_profile=new_load,
                health_profile=new_health,
                events_per_minute=epm,
                batch_size=batch_size,
                page_size=page_size,
                chaos_policy=chaos,
                error_injection=err_inj,
                auth_expire_every_n=auth_expire,
            ),
            chaos_changed,
        )
    )


@dataclass(frozen=True)
class ComponentTickResult:
    """Immutable telemetry returned by one deterministic component ``emit_tick()`` call."""

    component_id: str
    kind: UtilityComponentKind
    load_profile: LoadProfile
    health_profile: HealthProfile
    emitted_count: int
    ticked_at_utc: datetime
    bronze_uris: tuple[str, ...] = ()
    webhook_deliveries: int = 0
    errors: tuple[str, ...] = ()

    def to_json_dict(self) -> JsonDict:
        return {
            "component_id": self.component_id,
            "kind": self.kind.value,
            "load_profile": self.load_profile.value,
            "health_profile": self.health_profile.value,
            "emitted_count": self.emitted_count,
            "bronze_uris": list(self.bronze_uris),
            "webhook_deliveries": self.webhook_deliveries,
            "errors": list(self.errors),
            "ticked_at_utc": self.ticked_at_utc.isoformat(),
        }


@dataclass(frozen=True)
class ComponentStatusSnapshot:
    """Point-in-time health, profile, and lane-specific reconciliation telemetry for one component."""

    component_id: str
    kind: UtilityComponentKind
    mount_path: str
    load_profile: LoadProfile
    health_profile: HealthProfile
    events_per_minute: int
    batch_size: int
    page_size: int
    emitted_total: int
    received_total: int
    duplicate_attempts: int
    fault_counts: dict[str, int]
    emit_errors: int
    max_detection_latency_ms: float = 0.0
    last_tick_at_utc: datetime | None = None
    outages_emitted: int = 0
    bronze_drops_total: int = 0
    webhooks_delivered: int = 0
    discovery_records_served: int = 0
    mdm_batches_received: int = 0
    oms_outages_received: int = 0

    def to_json_dict(self) -> JsonDict:
        safe_max_latency = (
            round(self.max_detection_latency_ms, 3)
            if math.isfinite(self.max_detection_latency_ms)
            else 0.0
        )
        return {
            "component_id": self.component_id,
            "kind": self.kind.value,
            "mount_path": self.mount_path,
            "load_profile": self.load_profile.value,
            "health_profile": self.health_profile.value,
            "events_per_minute": self.events_per_minute,
            "batch_size": self.batch_size,
            "page_size": self.page_size,
            "emitted_total": self.emitted_total,
            "received_total": self.received_total,
            "duplicate_attempts": self.duplicate_attempts,
            "fault_counts": dict(self.fault_counts),
            "emit_errors": self.emit_errors,
            "max_detection_latency_ms": safe_max_latency,
            "outages_emitted": self.outages_emitted,
            "bronze_drops_total": self.bronze_drops_total,
            "webhooks_delivered": self.webhooks_delivered,
            "discovery_records_served": self.discovery_records_served,
            "mdm_batches_received": self.mdm_batches_received,
            "oms_outages_received": self.oms_outages_received,
            "last_tick_at_utc": (
                self.last_tick_at_utc.isoformat() if self.last_tick_at_utc is not None else None
            ),
        }
