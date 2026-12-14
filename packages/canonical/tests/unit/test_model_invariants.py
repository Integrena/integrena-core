"""Pure unit tests for canonical model timestamp, connection, premise, and meter invariants."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from canonical.enums import (
    CanonicalSyncEntityType,
    ConnectionAuthType,
    ConnectionCategory,
    ConnectionProtocol,
    SyncFromWindow,
    SyncMode,
    SyncTriggerType,
)
from canonical.models._timestamps import normalize_optional_utc
from canonical.models.connections import ConnectionEntityConfig, ConnectionSpec, SyncRun
from canonical.models.meter_asset import MeterAsset
from canonical.models.premise import Premise


def _make_base_connection() -> ConnectionSpec:
    result = ConnectionSpec.create(
        slug="sap-isu-west",
        name="SAP IS-U West",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.local",
        now_utc=datetime(2026, 6, 1, 12, 0, tzinfo=UTC),
    )
    return result.unwrap()


def _make_base_entity(connection_id: str) -> ConnectionEntityConfig:
    result = ConnectionEntityConfig.create(
        connection_id=connection_id,
        source_entity_name="premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        now_utc=datetime(2026, 6, 1, 12, 0, tzinfo=UTC),
    )
    return result.unwrap()


def test_normalize_optional_utc_uses_aware_default_now() -> None:
    eastern = timezone(timedelta(hours=-5))
    default_ts = datetime(2026, 6, 1, 7, 0, tzinfo=eastern)

    res = normalize_optional_utc(None, field_name="updated_at_utc", default_now=default_ts)

    assert res.is_ok
    assert res.unwrap() == datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


def test_normalize_optional_utc_rejects_naive_default_now() -> None:
    naive = datetime(2026, 6, 1, 12, 0)

    res = normalize_optional_utc(None, field_name="updated_at_utc", default_now=naive)

    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


def test_connection_spec_create_accepts_valid_relative_mtls_cert_path() -> None:
    res = ConnectionSpec.create(
        slug="itron-hes-mtls",
        name="Itron HES mTLS",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.SOAP,
        endpoint_url="https://hes.utility.local/soap",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="hes/itron-client.crt",
    )

    assert res.is_ok
    assert res.unwrap().mtls_cert_path == "hes/itron-client.crt"


def test_connection_spec_create_requires_secret_ref_for_api_key() -> None:
    res = ConnectionSpec.create(
        slug="sap-api-key",
        name="SAP API Key",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.local",
        auth_type=ConnectionAuthType.API_KEY,
    )

    assert res.is_err
    assert res.unwrap_err().code == "MISSING_SECRET_REF"


def test_connection_spec_create_requires_mtls_cert_path_for_mtls() -> None:
    res = ConnectionSpec.create(
        slug="hes-missing-cert",
        name="HES Missing Cert",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.SOAP,
        endpoint_url="https://hes.utility.local",
        auth_type=ConnectionAuthType.MTLS,
    )

    assert res.is_err
    assert res.unwrap_err().code == "MISSING_MTLS_CERT_PATH"


def test_connection_spec_create_rejects_naive_now_utc() -> None:
    res = ConnectionSpec.create(
        slug="sap-naive-ts",
        name="SAP Naive TS",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.local",
        now_utc=datetime(2026, 6, 1, 12, 0),
    )

    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


def test_connection_spec_with_updates_rejects_invalid_secret_ref() -> None:
    conn = _make_base_connection()

    res = conn.with_updates(secret_ref="bad secret with spaces")

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_SECRET_REF"


def test_connection_spec_with_updates_rejects_traversal_mtls_cert_path() -> None:
    conn = _make_base_connection()

    res = conn.with_updates(mtls_cert_path="../etc/passwd")

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_MTLS_CERT_PATH"


def test_connection_spec_with_updates_requires_secret_ref_for_oauth2() -> None:
    conn = _make_base_connection()

    res = conn.with_updates(auth_type=ConnectionAuthType.OAUTH2_CC)

    assert res.is_err
    assert res.unwrap_err().code == "MISSING_SECRET_REF"


def test_connection_spec_with_updates_requires_mtls_cert_path_for_mtls() -> None:
    conn = _make_base_connection()

    res = conn.with_updates(auth_type=ConnectionAuthType.MTLS)

    assert res.is_err
    assert res.unwrap_err().code == "MISSING_MTLS_CERT_PATH"


def test_connection_spec_with_updates_rejects_blank_name() -> None:
    conn = _make_base_connection()

    res = conn.with_updates(name="   ")

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_CONNECTION"


def test_connection_spec_with_updates_rejects_blank_endpoint_url() -> None:
    conn = _make_base_connection()

    res = conn.with_updates(endpoint_url="   ")

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_CONNECTION"


def test_connection_spec_with_updates_rejects_naive_now_utc() -> None:
    conn = _make_base_connection()

    res = conn.with_updates(
        endpoint_url="https://sap-v2.utility.local",
        now_utc=datetime(2026, 6, 2, 0, 0),
    )

    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


def test_connection_spec_with_updates_applies_valid_endpoint_url() -> None:
    conn = _make_base_connection()

    res = conn.with_updates(
        endpoint_url="https://sap-v2.utility.local",
        now_utc=datetime(2026, 6, 2, 0, 0, tzinfo=UTC),
    )

    assert res.is_ok
    assert res.unwrap().endpoint_url == "https://sap-v2.utility.local"


def test_connection_entity_create_rejects_invalid_webhook_secret_ref() -> None:
    res = ConnectionEntityConfig.create(
        connection_id="ig_con_1",
        source_entity_name="premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        sync_mode=SyncMode.WEBHOOK,
        webhook_secret_ref="invalid secret ref!",
    )

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_SECRET_REF"


def test_connection_entity_create_requires_date_for_custom_sync_from() -> None:
    res = ConnectionEntityConfig.create(
        connection_id="ig_con_1",
        source_entity_name="premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        sync_from=SyncFromWindow.CUSTOM,
    )

    assert res.is_err
    assert res.unwrap_err().code == "MISSING_SYNC_FROM_DATE"


def test_connection_entity_create_rejects_naive_custom_sync_from_date() -> None:
    res = ConnectionEntityConfig.create(
        connection_id="ig_con_1",
        source_entity_name="premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        sync_from=SyncFromWindow.CUSTOM,
        sync_from_at_utc=datetime(2026, 5, 1, 0, 0),
    )

    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


def test_connection_entity_create_normalizes_aware_custom_sync_from_date() -> None:
    eastern = timezone(timedelta(hours=-5))
    res = ConnectionEntityConfig.create(
        connection_id="ig_con_1",
        source_entity_name="premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        sync_from=SyncFromWindow.CUSTOM,
        sync_from_at_utc=datetime(2026, 5, 1, 7, 0, tzinfo=eastern),
    )

    assert res.is_ok
    assert res.unwrap().sync_from_at_utc == datetime(2026, 5, 1, 12, 0, tzinfo=UTC)


def test_connection_entity_create_rejects_naive_now_utc() -> None:
    res = ConnectionEntityConfig.create(
        connection_id="ig_con_1",
        source_entity_name="premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        now_utc=datetime(2026, 5, 1, 0, 0),
    )

    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


def test_connection_entity_with_policy_requires_interval_for_scheduled() -> None:
    entity = _make_base_entity("ig_con_1")

    res = entity.with_policy(
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        is_enabled=True,
        sync_mode=SyncMode.SCHEDULED,
        schedule_interval="  ",
        webhook_secret_ref=None,
    )

    assert res.is_err
    assert res.unwrap_err().code == "MISSING_SCHEDULE_INTERVAL"


def test_connection_entity_with_policy_rejects_invalid_webhook_secret_ref() -> None:
    entity = _make_base_entity("ig_con_1")

    res = entity.with_policy(
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        is_enabled=True,
        sync_mode=SyncMode.WEBHOOK,
        schedule_interval=None,
        webhook_secret_ref="bad webhook secret!",
    )

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_SECRET_REF"


def test_connection_entity_with_policy_requires_webhook_secret_for_webhook_mode() -> None:
    entity = _make_base_entity("ig_con_1")

    res = entity.with_policy(
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        is_enabled=True,
        sync_mode=SyncMode.WEBHOOK,
        schedule_interval=None,
        webhook_secret_ref=None,
    )

    assert res.is_err
    assert res.unwrap_err().code == "MISSING_WEBHOOK_SECRET_REF"


def test_connection_entity_with_policy_requires_date_for_custom_window() -> None:
    entity = _make_base_entity("ig_con_1")

    res = entity.with_policy(
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        is_enabled=True,
        sync_mode=SyncMode.MANUAL,
        schedule_interval=None,
        webhook_secret_ref=None,
        sync_from=SyncFromWindow.CUSTOM,
    )

    assert res.is_err
    assert res.unwrap_err().code == "MISSING_SYNC_FROM_DATE"


def test_connection_entity_with_policy_rejects_naive_custom_window_date() -> None:
    entity = _make_base_entity("ig_con_1")

    res = entity.with_policy(
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        is_enabled=True,
        sync_mode=SyncMode.MANUAL,
        schedule_interval=None,
        webhook_secret_ref=None,
        sync_from=SyncFromWindow.CUSTOM,
        sync_from_at_utc=datetime(2026, 4, 1, 0, 0),
    )

    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


def test_connection_entity_with_policy_rejects_naive_now_utc() -> None:
    entity = _make_base_entity("ig_con_1")

    res = entity.with_policy(
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        is_enabled=True,
        sync_mode=SyncMode.MANUAL,
        schedule_interval=None,
        webhook_secret_ref=None,
        sync_from=SyncFromWindow.CUSTOM,
        sync_from_at_utc=datetime(2026, 4, 1, 0, 0, tzinfo=UTC),
        now_utc=datetime(2026, 6, 1, 0, 0),
    )

    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


def test_sync_run_queued_rejects_naive_timestamp() -> None:
    with pytest.raises(ValueError, match="timezone-aware UTC"):
        SyncRun.queued(
            connection_entity_id="ig_cen_1",
            trigger_type=SyncTriggerType.MANUAL,
            correlation_id="corr-1",
            now_utc=datetime(2026, 6, 1, 12, 0),
        )


def test_premise_create_rejects_blank_premise_code() -> None:
    res = Premise.create(premise_code="   ")

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_PREMISE_CODE"


def test_premise_create_rejects_non_finite_latitude() -> None:
    res = Premise.create(premise_code="PRM-1", latitude=Decimal("NaN"))

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_COORDINATES"


def test_premise_create_rejects_non_finite_longitude() -> None:
    res = Premise.create(premise_code="PRM-1", longitude=Decimal("Infinity"))

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_COORDINATES"


def test_premise_create_rejects_overlong_country_code() -> None:
    res = Premise.create(premise_code="PRM-1", country_code="UNITEDSTATES")

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_COUNTRY_CODE"


def test_premise_create_rejects_naive_updated_at_utc() -> None:
    res = Premise.create(premise_code="PRM-1", updated_at_utc=datetime(2026, 6, 1, 0, 0))

    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


def test_meter_asset_create_rejects_blank_serial() -> None:
    res = MeterAsset.create(
        meter_serial="   ",
        iana_timezone="America/New_York",
        effective_from_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
    )

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_METER_SERIAL"


def test_meter_asset_create_rejects_blank_timezone() -> None:
    res = MeterAsset.create(
        meter_serial="MTR-100",
        iana_timezone="   ",
        effective_from_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
    )

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_TIMEZONE"


def test_meter_asset_create_rejects_non_finite_multiplier() -> None:
    res = MeterAsset.create(
        meter_serial="MTR-100",
        iana_timezone="America/New_York",
        effective_from_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
        multiplier=Decimal("NaN"),
    )

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_MULTIPLIER"


def test_meter_asset_create_rejects_too_few_register_digits() -> None:
    res = MeterAsset.create(
        meter_serial="MTR-100",
        iana_timezone="America/New_York",
        effective_from_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
        register_digits=3,
    )

    assert res.is_err
    assert res.unwrap_err().code == "INVALID_REGISTER_DIGITS"


def test_meter_asset_create_rejects_naive_updated_at_utc() -> None:
    res = MeterAsset.create(
        meter_serial="MTR-100",
        iana_timezone="America/New_York",
        effective_from_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
        updated_at_utc=datetime(2026, 6, 2, 0, 0),
    )

    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


def test_meter_asset_create_accepts_aware_updated_at_utc() -> None:
    eastern = timezone(timedelta(hours=-5))
    res = MeterAsset.create(
        meter_serial="MTR-100",
        iana_timezone="America/New_York",
        effective_from_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
        updated_at_utc=datetime(2026, 6, 2, 7, 0, tzinfo=eastern),
    )

    assert res.is_ok
    assert res.unwrap().updated_at_utc == datetime(2026, 6, 2, 12, 0, tzinfo=UTC)


def test_meter_asset_close_at_rejects_naive_timestamp() -> None:
    asset = MeterAsset.create(
        meter_serial="MTR-100",
        iana_timezone="America/New_York",
        effective_from_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
    ).unwrap()

    res = asset.close_at(datetime(2026, 7, 1, 0, 0))

    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"
