"""Pure unit tests for platform/seedwork primitives and typed error hierarchy."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from types import MappingProxyType
from typing import ClassVar

import pytest

from seedwork import (
    UNSET,
    AggregateRoot,
    AuthenticationError,
    AuthorizationError,
    ConflictError,
    DomainError,
    DomainErrorProtocol,
    DomainEvent,
    ErrorCategory,
    InternalError,
    NotFoundError,
    PayloadTooLargeError,
    RateLimitedError,
    ReadOnlyJsonValue,
    Result,
    TransientError,
    UnsetType,
    UpstreamFailureError,
    ValidationError,
    generate_id,
    resolve_unset,
)


@dataclass(kw_only=True, eq=False)
class _SampleAggregate(AggregateRoot):
    ID_PREFIX: ClassVar[str] = "sample"
    aggregate_id: str


@pytest.mark.unit
def test_result_ok_wraps_none_legitimately() -> None:
    res: Result[None, DomainError] = Result.ok(None)
    assert res.is_ok
    assert not res.is_err
    assert res.unwrap() is None


@pytest.mark.unit
def test_result_fail_wraps_typed_error() -> None:
    err = NotFoundError(code="ITEM_NOT_FOUND", message="missing")
    res: Result[str, DomainError] = Result.fail(err)
    assert res.is_err
    assert not res.is_ok
    assert res.unwrap_err() is err


@pytest.mark.unit
def test_result_rejects_empty_instantiation() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        Result()


@pytest.mark.unit
def test_result_rejects_dual_slot_instantiation() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        Result(_value="ok", _error=ValidationError(code="ERR", message="bad"))


@pytest.mark.unit
def test_result_unwrap_guards_opposite_variant() -> None:
    failed: Result[str, DomainError] = Result.fail(ValidationError(code="ERR", message="failed"))
    with pytest.raises(ValueError, match="Cannot unwrap failed Result"):
        failed.unwrap()
    ok: Result[str, DomainError] = Result.ok("value")
    with pytest.raises(ValueError, match="Cannot unwrap_err on successful Result"):
        ok.unwrap_err()


@pytest.mark.unit
def test_domain_error_rejects_empty_code_or_message() -> None:
    with pytest.raises(ValueError, match="code must be non-empty"):
        ValidationError(code="   ", message="bad")
    with pytest.raises(ValueError, match="message must be non-empty"):
        ValidationError(code="BAD", message="   ")


@pytest.mark.unit
def test_domain_error_rejects_retry_after_when_non_retryable() -> None:
    with pytest.raises(ValueError, match="non-retryable"):
        ValidationError(code="BAD_INPUT", message="bad", retry_after_seconds=5.0)
    with pytest.raises(ValueError, match="non-retryable"):
        DomainError(
            code="BAD_INPUT",
            message="bad",
            category=ErrorCategory.VALIDATION,
            retry_after_seconds=5.0,
        )


@pytest.mark.unit
@pytest.mark.parametrize("bad_delay", [float("nan"), float("inf"), float("-inf"), -1.0, True])
def test_domain_error_rejects_invalid_retry_after_values(bad_delay: float) -> None:
    with pytest.raises(ValueError, match="finite non-negative"):
        RateLimitedError(code="HTTP_429", message="slow down", retry_after_seconds=bad_delay)


@pytest.mark.unit
def test_domain_error_requires_retry_after_for_rate_limited_category() -> None:
    with pytest.raises(ValueError, match="RATE_LIMITED"):
        DomainError(code="HTTP_429", message="slow down", category=ErrorCategory.RATE_LIMITED)


@pytest.mark.unit
def test_domain_error_freezes_nested_details_hashably() -> None:
    nested_dict: dict[str, str] = {"k": "v"}
    raw: dict[str, ReadOnlyJsonValue] = {
        "field": "meter_serial",
        "nested": nested_dict,
        "items": ["a", "b"],
    }
    err = ValidationError(code="BAD_INPUT", message="bad", details=raw)
    raw["field"] = "mutated"
    nested_dict["k"] = "mutated"
    assert isinstance(err.details, MappingProxyType)
    assert err.details["field"] == "meter_serial"
    assert isinstance(err.details["nested"], MappingProxyType)
    assert err.details["nested"]["k"] == "v"
    assert err.details["items"] == ("a", "b")
    assert isinstance(hash(err), int)


@pytest.mark.unit
def test_domain_error_derives_retryable_from_category_when_omitted() -> None:
    transient = DomainError(code="T", message="transient", category=ErrorCategory.TRANSIENT)
    validation = DomainError(code="V", message="invalid", category=ErrorCategory.VALIDATION)
    assert transient.retryable is True
    assert validation.retryable is False


@pytest.mark.unit
@pytest.mark.parametrize(
    ("error", "expected_category", "expected_retryable"),
    [
        (ValidationError(code="E", message="m"), ErrorCategory.VALIDATION, False),
        (NotFoundError(code="E", message="m"), ErrorCategory.NOT_FOUND, False),
        (ConflictError(code="E", message="m"), ErrorCategory.CONFLICT, False),
        (AuthenticationError(code="E", message="m"), ErrorCategory.AUTHENTICATION, False),
        (AuthorizationError(code="E", message="m"), ErrorCategory.AUTHORIZATION, False),
        (PayloadTooLargeError(code="E", message="m"), ErrorCategory.PAYLOAD_TOO_LARGE, False),
        (
            RateLimitedError(code="E", message="m", retry_after_seconds=10.0),
            ErrorCategory.RATE_LIMITED,
            True,
        ),
        (TransientError(code="E", message="m"), ErrorCategory.TRANSIENT, True),
        (UpstreamFailureError(code="E", message="m"), ErrorCategory.UPSTREAM_FAILURE, False),
        (InternalError(code="E", message="m"), ErrorCategory.INTERNAL, False),
    ],
)
def test_semantic_error_subclasses_pin_category_metadata(
    error: DomainErrorProtocol,
    expected_category: ErrorCategory,
    expected_retryable: bool,
) -> None:
    assert error.category is expected_category
    assert error.retryable is expected_retryable


@pytest.mark.unit
def test_aggregate_root_drains_domain_events_atomically() -> None:
    agg = _SampleAggregate(aggregate_id=_SampleAggregate.new_id())
    assert agg.aggregate_id.startswith("sample_")
    event = DomainEvent(event_type="sample.created", aggregate_id=agg.aggregate_id)
    agg.add_domain_event(event)
    assert agg.domain_events == (event,)
    drained = agg.pull_domain_events()
    assert drained == [event]
    assert not agg.domain_events


@pytest.mark.unit
def test_domain_event_validates_fields_normalizes_utc_uses_generic_prefix() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    ev = DomainEvent(
        event_type="sample.created",
        aggregate_id="agg_1",
        occurred_at_utc=datetime(2026, 1, 1, 5, 30, tzinfo=ist),
    )
    assert ev.event_id.startswith("evt_")
    assert ev.occurred_at_utc == datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    with pytest.raises(ValueError, match="event_type"):
        DomainEvent(event_type="  ", aggregate_id="agg_1")
    with pytest.raises(ValueError, match="aggregate_id"):
        DomainEvent(event_type="x.y", aggregate_id=" ")
    with pytest.raises(ValueError, match="event_id"):
        DomainEvent(event_type="x.y", aggregate_id="agg_1", event_id="   ")
    with pytest.raises(ValueError, match="timezone-aware"):
        DomainEvent(
            event_type="x.y",
            aggregate_id="agg_1",
            occurred_at_utc=datetime(2026, 1, 1, 0, 0),
        )


@pytest.mark.unit
def test_generate_id_rejects_invalid_prefix_or_byte_length() -> None:
    with pytest.raises(ValueError, match="ID prefix"):
        generate_id("  ")
    with pytest.raises(ValueError, match="ID prefix"):
        generate_id("ig_mtr_")
    with pytest.raises(ValueError, match="ID prefix"):
        generate_id("bad prefix")
    with pytest.raises(ValueError, match="positive integer"):
        generate_id("ok", byte_length=0)
    with pytest.raises(ValueError, match="positive integer"):
        generate_id("ok", byte_length=True)


@pytest.mark.unit
def test_unset_type_is_singleton_sentinel() -> None:
    assert UnsetType() is UNSET
    assert resolve_unset(UNSET, "existing") == "existing"
    assert resolve_unset(None, "existing") is None
    assert resolve_unset("new", "existing") == "new"
