"""Narrow PG16 SAVEPOINT integration tests for OpsReadRepository orphan quality checks."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    Consumer,
    ConsumerType,
    GridTopology,
    MeterAsset,
    MeterHesBinding,
    PhaseConfiguration,
    Premise,
    PremiseType,
    ServicePoint,
)
from energy.entities.repositories import (
    SqlAlchemyConsumerRepository,
    SqlAlchemyGridTopologyRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyMeterHesBindingRepository,
    SqlAlchemyOpsReadRepository,
    SqlAlchemyPremiseRepository,
    SqlAlchemyServicePointRepository,
)


@pytest.mark.narrow_integration
async def test_orphan_quality_checks_lifecycle_pg(
    db_session: AsyncSession,
) -> None:
    consumer_repo = SqlAlchemyConsumerRepository(db_session)
    premise_repo = SqlAlchemyPremiseRepository(db_session)
    sp_repo = SqlAlchemyServicePointRepository(db_session)
    meter_repo = SqlAlchemyMeterAssetRepository(db_session)
    binding_repo = SqlAlchemyMeterHesBindingRepository(db_session)
    topo_repo = SqlAlchemyGridTopologyRepository(db_session)
    read_repo = SqlAlchemyOpsReadRepository(db_session)

    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    orphan_sp = "SP-ORPHAN-PG-1"
    orphan_serial = "MTR-ORPHAN-PG-1"

    assert (
        await meter_repo.upsert_scd2(
            MeterAsset.create(
                meter_serial=orphan_serial,
                iana_timezone="America/Chicago",
                effective_from_utc=now,
                service_point_code=orphan_sp,
            ).unwrap()
        )
    ).is_ok
    assert (
        await topo_repo.upsert(
            GridTopology.create(
                service_point_code=orphan_sp,
                substation_id="SUB-PG-1",
                feeder_id="FDR-PG-9",
                transformer_id="TX-PG-9",
                phase_configuration=PhaseConfiguration.ABC,
            ).unwrap()
        )
    ).is_ok

    checks_with_orphans = {c.check_key: c for c in await read_repo.get_orphan_quality_checks()}
    assert orphan_serial in checks_with_orphans["meter_assets_missing_service_point"].sample_keys
    assert orphan_serial in checks_with_orphans["meter_assets_missing_hes_binding"].sample_keys
    assert orphan_sp in checks_with_orphans["grid_topology_missing_service_point"].sample_keys

    # Link remaining CIM entities by business keys (no cross-entity FKs)
    assert (
        await consumer_repo.upsert(
            Consumer.create(
                account_number="ACC-PG-001",
                full_name="Ada Lovelace",
                consumer_type=ConsumerType.COMMERCIAL,
                email="ada@utility.example",
            ).unwrap()
        )
    ).is_ok
    assert (
        await premise_repo.upsert(
            Premise.create(
                premise_code="PRM-PG-001",
                street_address="100 Grid Way",
                city="Austin",
                postal_code="78701",
                premise_type=PremiseType.COMMERCIAL,
            ).unwrap()
        )
    ).is_ok
    assert (
        await sp_repo.upsert(
            ServicePoint.create(
                service_point_code=orphan_sp,
                premise_code="PRM-PG-001",
                account_number="ACC-PG-001",
                service_class="COM-TOU",
            ).unwrap()
        )
    ).is_ok
    assert (
        await binding_repo.upsert(
            MeterHesBinding.create(
                meter_serial=orphan_serial,
                hes_vendor="landis_gyr",
                hes_endpoint_key="lg-pg-01",
                hes_device_id="DEV-ORPHAN-PG-1",
            ).unwrap()
        )
    ).is_ok

    assert await read_repo.count_consumers(query="ACC-PG-001") == 1
    assert await read_repo.count_premises(query="PRM-PG-001") == 1
    assert await read_repo.count_service_points(query=orphan_sp) == 1
    assert await read_repo.count_meter_hes_bindings(query=orphan_serial) == 1
    assert await read_repo.count_grid_topology(query=orphan_sp) == 1

    checks_resolved = {c.check_key: c for c in await read_repo.get_orphan_quality_checks()}
    assert orphan_serial not in checks_resolved["meter_assets_missing_service_point"].sample_keys
    assert orphan_serial not in checks_resolved["meter_assets_missing_hes_binding"].sample_keys
    assert orphan_sp not in checks_resolved["grid_topology_missing_service_point"].sample_keys
    assert checks_resolved["service_points_missing_premise"].orphan_count == 0
    assert checks_resolved["service_points_missing_consumer"].orphan_count == 0
