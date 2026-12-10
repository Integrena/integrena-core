"""Pure unit tests for explicit SQLAlchemy Data Mappers and BatchManifest repository invariants."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from canonical import BatchManifest, BatchStatus, HesVendor, MeterAsset
from database import Base
from energy_store import (
    BatchManifestRecord,
    ConnectionOAuthTokenRecord,
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyMeterAssetRepository,
    batch_manifest_to_domain,
    batch_manifest_to_record,
    meter_asset_to_domain,
    meter_asset_to_record,
    oauth2_token_to_domain,
)
from seedwork import DomainError, InternalError, Result


class _ScalarResult:
    def __init__(self, item: object | None) -> None:
        self._item = item

    def scalar_one_or_none(self) -> object | None:
        return self._item


class _StubManifestSession:
    def __init__(self, initial: BatchManifestRecord | None = None) -> None:
        self.record: BatchManifestRecord | None = initial
        self.flushed = False

    async def get(self, entity: object, ident: object, **kwargs: object) -> object | None:
        _ = (entity, kwargs)
        if self.record is not None and self.record.id == ident:
            return self.record
        return None

    async def execute(self, statement: object, *args: object, **kwargs: object) -> _ScalarResult:
        _ = (statement, args, kwargs)
        return _ScalarResult(self.record)

    def add(self, instance: object, _warn: bool = True) -> None:
        if isinstance(instance, BatchManifestRecord):
            self.record = instance

    @contextlib.asynccontextmanager
    async def begin_nested(self) -> AsyncIterator[None]:
        yield

    async def flush(self, objects: Sequence[object] | None = None) -> None:
        _ = objects
        self.flushed = True


@pytest.mark.unit
def test_meter_asset_mapper_round_trips_all_fields() -> None:
    asset = MeterAsset.create(
        meter_serial="ZNS-7788",
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        hes_device_id="DEV-7788",
        iana_timezone="Asia/Kolkata",
        effective_from_utc=datetime(2026, 10, 1, 0, 0, tzinfo=UTC),
        service_point_id="SP-7788",
        premise_id="PRM-10",
        sap_equipment_id="SAP-EQ-9",
        transformer_id="TX-44",
        feeder_id="FDR-11",
        multiplier=Decimal("2.500000"),
        register_digits=6,
        is_solar_bidirectional=True,
        external_ids={"cis": "CIS-77"},
    ).unwrap()

    orm_record = meter_asset_to_record(asset)
    restored = meter_asset_to_domain(orm_record)
    assert restored == asset


@pytest.mark.unit
def test_batch_manifest_mapper_round_trips_normalized_batch() -> None:
    received = BatchManifest.received(
        hes_vendor=HesVendor.ITRON.value,
        hes_endpoint_key="itron_east",
        bronze_uri="s3://integrena-data/bronze/itron/raw.xml",
        bronze_sha256="b" * 64,
        bronze_bytes=4096,
        raw_row_count=500,
        received_at_utc=datetime(2026, 10, 31, 1, 0, tzinfo=UTC),
        correlation_id="corr-500",
    ).unwrap()
    normalized = received.mark_normalized(
        silver_uri="s3://integrena-data/silver/itron/data.parquet",
        quarantine_uri="s3://integrena-data/quarantine/itron/q.parquet",
        valid_row_count=480,
        quarantined_row_count=15,
        duplicate_row_count=5,
        normalized_at_utc=datetime(2026, 10, 31, 1, 5, tzinfo=UTC),
    ).unwrap()

    orm_record = batch_manifest_to_record(normalized)
    restored = batch_manifest_to_domain(orm_record)
    assert restored == normalized


@pytest.mark.unit
async def test_batch_manifest_repository_inserts_updates_enforces_state_machine() -> None:
    received = BatchManifest.received(
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        bronze_uri="memory://cell/bronze/z.json",
        bronze_sha256="c" * 64,
        bronze_bytes=128,
        raw_row_count=10,
        received_at_utc=datetime(2026, 10, 31, 1, 0, tzinfo=UTC),
    ).unwrap()
    session = _StubManifestSession()
    repo = SqlAlchemyBatchManifestRepository(cast(AsyncSession, session))

    # Insert new manifest
    saved = (await repo.save(received)).unwrap()
    assert saved.id == received.id
    assert (await repo.get_by_id(received.id)) is not None
    assert (await repo.get_by_bronze_sha256("C" * 64)) is not None

    # Valid transition RECEIVED -> PROCESSING -> NORMALIZED
    processing = saved.mark_processing().unwrap()
    saved_proc = (await repo.save(processing)).unwrap()
    assert saved_proc.status is BatchStatus.PROCESSING

    normalized = saved_proc.mark_normalized(
        silver_uri="memory://cell/silver/z.parquet",
        quarantine_uri=None,
        valid_row_count=10,
        quarantined_row_count=0,
        duplicate_row_count=0,
        normalized_at_utc=datetime(2026, 10, 31, 1, 5, tzinfo=UTC),
    ).unwrap()
    saved_norm = (await repo.save(normalized)).unwrap()
    assert saved_norm.status is BatchStatus.NORMALIZED

    # Terminal NORMALIZED -> FAILED is blocked by repository state-machine guard!
    regressed = replace(saved_norm, status=BatchStatus.FAILED)
    blocked = await repo.save(regressed)
    assert blocked.is_err
    assert blocked.unwrap_err().code == "ILLEGAL_BATCH_TRANSITION"

    # Different bronze_sha256 for existing batch_id is rejected
    wrong_sha = replace(saved_norm, bronze_sha256="f" * 64)
    assert (await repo.save(wrong_sha)).unwrap_err().code == "BATCH_ID_CONFLICT"

    # NORMALIZED -> DELIVERED transitions cleanly
    delivered = replace(saved_norm, status=BatchStatus.DELIVERED)
    assert (await repo.save(delivered)).unwrap().status is BatchStatus.DELIVERED


@pytest.mark.unit
async def test_batch_manifest_repository_rejects_negative_unbalanced_metrics() -> None:
    received = BatchManifest.received(
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        bronze_uri="memory://cell/bronze/z2.json",
        bronze_sha256="d" * 64,
        bronze_bytes=128,
        raw_row_count=10,
        received_at_utc=datetime(2026, 10, 31, 1, 0, tzinfo=UTC),
    ).unwrap()
    repo = SqlAlchemyBatchManifestRepository(cast(AsyncSession, _StubManifestSession()))

    neg = replace(received, valid_row_count=-1)
    assert (await repo.save(neg)).unwrap_err().code == "INVALID_BATCH_METRICS"

    unbalanced = replace(received, status=BatchStatus.NORMALIZED, valid_row_count=5)
    assert (await repo.save(unbalanced)).unwrap_err().code == "ZERO_LOSS_RECONCILIATION_MISMATCH"


@pytest.mark.unit
def test_oauth2_token_to_domain_decrypts_explicit_fields() -> None:
    class _PrefixCipher:
        def encrypt(self, plaintext: str) -> str:
            return f"enc:{plaintext}"

        def decrypt(self, ciphertext: str) -> Result[str, DomainError]:
            if not ciphertext.startswith("enc:"):
                return Result.fail(
                    InternalError(
                        code="TOKEN_DECRYPT_FAILED",
                        message="bad prefix",
                        remediation_hint="retry",
                    )
                )
            return Result.ok(ciphertext.removeprefix("enc:"))

    now = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
    orm_row = ConnectionOAuthTokenRecord(
        connection_id="ig_con_1",
        access_token_ciphertext="enc:tok-abc",
        refresh_token_ciphertext="enc:rt-xyz",
        token_type="Bearer",
        expires_at_utc=now,
        updated_at_utc=now,
    )
    mapped = oauth2_token_to_domain(orm_row, cipher=_PrefixCipher())
    assert mapped.is_ok
    domain = mapped.unwrap()
    assert domain.connection_id == "ig_con_1"
    assert domain.access_token == "tok-abc"
    assert domain.refresh_token == "rt-xyz"
    assert "tok-abc" not in repr(domain)
    assert "rt-xyz" not in repr(domain)

    corrupt_row = ConnectionOAuthTokenRecord(
        connection_id="ig_con_1",
        access_token_ciphertext="corrupt",
        refresh_token_ciphertext=None,
        token_type="Bearer",
        expires_at_utc=now,
        updated_at_utc=now,
    )
    assert oauth2_token_to_domain(corrupt_row, cipher=_PrefixCipher()).unwrap_err().code == (
        "TOKEN_DECRYPT_FAILED"
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_meter_asset_repository_rejects_unbounded_pagination_limit() -> None:
    repo = SqlAlchemyMeterAssetRepository(cast("AsyncSession", _StubManifestSession()))
    with pytest.raises(ValueError, match="limit must be between"):
        await repo.list_current_by_hes("zonos", limit=0)
    with pytest.raises(ValueError, match="limit must be between"):
        await repo.list_current_by_hes("zonos", limit=50_000)


@pytest.mark.unit
def test_energy_store_registers_all_15_canonical_tables_on_base_metadata() -> None:
    expected_energy_tables = {
        "meter_assets",
        "batch_manifests",
        "extraction_jobs",
        "extraction_slices",
        "delivery_ledger",
        "outages",
        "audit_log",
        "raw_event_audit",
        "global_entity_map",
        "service_orders",
        "work_orders",
        "connections",
        "connection_entities",
        "sync_runs",
        "connection_oauth_tokens",
    }
    assert expected_energy_tables.issubset(set(Base.metadata.tables.keys()))
    constraint_names = {c.name for c in Base.metadata.tables["batch_manifests"].constraints}
    assert "ck_batch_zero_loss" in constraint_names
