"""Pure IEC 61968 CIM Consumer (Customer / Billing Account) domain model."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from energy.entities.models.enums import ConsumerLifecycleStatus, ConsumerType
from energy.entities.models.ids import EnergyIdPrefix
from seedwork import DomainError, Result, ValidationError, generate_id
from seedwork.validation import normalize_optional_utc


@dataclass(frozen=True)
class Consumer:
    """Authoritative utility customer / billing account master record."""

    id: str
    account_number: str
    full_name: str
    consumer_type: ConsumerType = ConsumerType.RESIDENTIAL
    email: str | None = None
    phone: str | None = None
    billing_cycle: str | None = None
    lifecycle_status: ConsumerLifecycleStatus = ConsumerLifecycleStatus.ACTIVE
    is_life_support: bool = False
    is_critical_infrastructure: bool = False
    effective_from_utc: datetime | None = None
    source_connection_id: str | None = None
    source_event_id: str | None = None
    updated_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        account_number: str,
        full_name: str,
        consumer_type: ConsumerType = ConsumerType.RESIDENTIAL,
        email: str | None = None,
        phone: str | None = None,
        billing_cycle: str | None = None,
        lifecycle_status: ConsumerLifecycleStatus = ConsumerLifecycleStatus.ACTIVE,
        is_life_support: bool = False,
        is_critical_infrastructure: bool = False,
        effective_from_utc: datetime | None = None,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
        updated_at_utc: datetime | None = None,
        consumer_id: str | None = None,
    ) -> Result[Consumer, DomainError]:
        clean_account = account_number.strip()
        if not clean_account:
            return Result.fail(
                ValidationError(
                    code="INVALID_ACCOUNT_NUMBER",
                    message="account_number must be non-empty.",
                    remediation_hint="Provide a non-blank customer account number from CIS.",
                )
            )
        clean_name = full_name.strip()
        if not clean_name:
            return Result.fail(
                ValidationError(
                    code="INVALID_CONSUMER_NAME",
                    message="full_name must be non-empty.",
                    remediation_hint="Provide a non-blank customer display name from CIS.",
                )
            )
        clean_email = email.strip() if email and email.strip() else None
        if clean_email is not None:
            local_part, sep, domain_part = clean_email.partition("@")
            if (
                not sep
                or not local_part
                or not domain_part
                or "." not in domain_part
                or any(ch.isspace() for ch in clean_email)
            ):
                # Never interpolate PII value into validation error message.
                return Result.fail(
                    ValidationError(
                        code="INVALID_CONSUMER_EMAIL",
                        message="Consumer email field is malformed.",
                        remediation_hint="Verify email format in CIS customer master data.",
                    )
                )
        utc_eff: datetime | None = None
        if effective_from_utc is not None:
            eff_res = normalize_optional_utc(
                effective_from_utc,
                field_name="effective_from_utc",
            )
            if eff_res.is_err:
                return Result.fail(eff_res.unwrap_err())
            utc_eff = eff_res.unwrap()
        upd_res = normalize_optional_utc(updated_at_utc, field_name="updated_at_utc")
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        utc_upd = upd_res.unwrap()
        return Result.ok(
            cls(
                id=(consumer_id.strip() if consumer_id and consumer_id.strip() else None)
                or generate_id(EnergyIdPrefix.CONSUMER),
                account_number=clean_account,
                full_name=clean_name,
                consumer_type=consumer_type,
                email=clean_email,
                phone=phone.strip() if phone and phone.strip() else None,
                billing_cycle=(
                    billing_cycle.strip() if billing_cycle and billing_cycle.strip() else None
                ),
                lifecycle_status=lifecycle_status,
                is_life_support=is_life_support,
                is_critical_infrastructure=is_critical_infrastructure,
                effective_from_utc=utc_eff,
                source_connection_id=(
                    source_connection_id.strip()
                    if source_connection_id and source_connection_id.strip()
                    else None
                ),
                source_event_id=(
                    source_event_id.strip() if source_event_id and source_event_id.strip() else None
                ),
                updated_at_utc=utc_upd,
            )
        )
