"""PostgreSQL 16 nested-SAVEPOINT narrow integration tests for IEC 61968 CIM master data repos."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    CommodityType,
    Consumer,
    ConsumerLifecycleStatus,
    ConsumerType,
    EnergyIdPrefix,
    GridTopology,
    HesProtocol,
    MeterHesBinding,
    PhaseConfiguration,
    Premise,
    PremiseType,
    ServicePoint,
    ServicePointLifecycleStatus,
)
from energy.entities.repositories import (
    SqlAlchemyConsumerRepository,
    SqlAlchemyGridTopologyRepository,
    SqlAlchemyMeterHesBindingRepository,
    SqlAlchemyPremiseRepository,
    SqlAlchemyServicePointRepository,
)
from seedwork import ValidationError, generate_id

_NOW = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_consumer_repository_inserts_updates_and_reads_by_id_or_account(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyConsumerRepository(db_session)
    acct = f"ACCT-{generate_id(EnergyIdPrefix.CONSUMER)[-8:]}"
    created = Consumer(
        id=generate_id(EnergyIdPrefix.CONSUMER),
        account_number=acct,
        full_name="Ada Lovelace",
        consumer_type=ConsumerType.RESIDENTIAL,
        email="ada@example.test",
        phone="+1-555-0100",
        billing_cycle="CYCLE-01",
        lifecycle_status=ConsumerLifecycleStatus.ACTIVE,
        is_life_support=True,
        is_critical_infrastructure=False,
        effective_from_utc=_NOW,
        updated_at_utc=_NOW,
    )
    ins_res = await repo.upsert(created)
    assert ins_res.is_ok
    assert (await repo.get_by_id(created.id)) == created
    assert (await repo.get_by_account_number(acct)) == created
    assert await repo.get_by_id("ig_con_missing") is None

    updated = Consumer(
        id=generate_id(EnergyIdPrefix.CONSUMER),
        account_number=acct,
        full_name="Ada Byron",
        consumer_type=ConsumerType.COMMERCIAL,
        email="ada.byron@example.test",
        phone="+1-555-0199",
        billing_cycle="CYCLE-02",
        lifecycle_status=ConsumerLifecycleStatus.SUSPENDED,
        is_life_support=False,
        is_critical_infrastructure=True,
        effective_from_utc=_NOW,
        updated_at_utc=_NOW,
    )
    upd_res = await repo.upsert(updated)
    assert upd_res.is_ok
    saved = upd_res.unwrap()
    assert saved.id == created.id
    assert saved.full_name == "Ada Byron"
    assert saved.consumer_type is ConsumerType.COMMERCIAL
    assert saved.is_critical_infrastructure is True


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_consumer_repository_rejects_invalid_source_connection_fk(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyConsumerRepository(db_session)
    bad = Consumer(
        id=generate_id(EnergyIdPrefix.CONSUMER),
        account_number=f"ACCT-FK-{generate_id(EnergyIdPrefix.CONSUMER)[-8:]}",
        full_name="Missing Conn",
        source_connection_id="ig_con_nonexistent_fk",
        updated_at_utc=_NOW,
    )
    res = await repo.upsert(bad)
    assert res.is_err
    assert isinstance(res.unwrap_err(), ValidationError)
    assert res.unwrap_err().code == "INVALID_LINEAGE_REFERENCE"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_premise_repository_inserts_updates_and_reads(db_session: AsyncSession) -> None:
    repo = SqlAlchemyPremiseRepository(db_session)
    code = f"PRM-{generate_id(EnergyIdPrefix.PREMISE)[-8:]}"
    premise = Premise(
        id=generate_id(EnergyIdPrefix.PREMISE),
        premise_code=code,
        street_address="100 Grid Way",
        city="Austin",
        state_region="TX",
        postal_code="78701",
        country_code="US",
        premise_type=PremiseType.RESIDENTIAL,
        latitude=Decimal("30.267200"),
        longitude=Decimal("-97.743100"),
        updated_at_utc=_NOW,
    )
    assert (await repo.upsert(premise)).is_ok
    assert (await repo.get_by_id(premise.id)) == premise
    assert (await repo.get_by_code(code)) == premise

    revised = Premise(
        id=generate_id(EnergyIdPrefix.PREMISE),
        premise_code=code,
        street_address="200 Substation Blvd",
        city="Austin",
        state_region="TX",
        postal_code="78702",
        country_code="US",
        premise_type=PremiseType.COMMERCIAL,
        latitude=Decimal("30.268000"),
        longitude=Decimal("-97.742000"),
        updated_at_utc=_NOW,
    )
    upd = await repo.upsert(revised)
    assert upd.is_ok
    assert upd.unwrap().id == premise.id
    assert upd.unwrap().street_address == "200 Substation Blvd"

    bad = Premise(
        id=generate_id(EnergyIdPrefix.PREMISE),
        premise_code=f"PRM-FK-{generate_id(EnergyIdPrefix.PREMISE)[-8:]}",
        source_connection_id="ig_con_nonexistent_fk",
        updated_at_utc=_NOW,
    )
    fk_res = await repo.upsert(bad)
    assert fk_res.is_err
    assert fk_res.unwrap_err().code == "INVALID_LINEAGE_REFERENCE"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_service_point_repository_inserts_updates_and_reads(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyServicePointRepository(db_session)
    code = f"SP-{generate_id(EnergyIdPrefix.SERVICE_POINT)[-8:]}"
    sp = ServicePoint(
        id=generate_id(EnergyIdPrefix.SERVICE_POINT),
        service_point_code=code,
        premise_code="PRM-100",
        account_number="ACCT-100",
        commodity_type=CommodityType.ELECTRIC,
        voltage_level="240V",
        service_class="RES",
        lifecycle_status=ServicePointLifecycleStatus.ENERGIZED,
        updated_at_utc=_NOW,
    )
    assert (await repo.upsert(sp)).is_ok
    assert (await repo.get_by_id(sp.id)) == sp
    assert (await repo.get_by_code(code)) == sp

    revised = ServicePoint(
        id=generate_id(EnergyIdPrefix.SERVICE_POINT),
        service_point_code=code,
        premise_code="PRM-200",
        account_number="ACCT-200",
        commodity_type=CommodityType.GAS,
        voltage_level=None,
        service_class="COM",
        lifecycle_status=ServicePointLifecycleStatus.DE_ENERGIZED,
        updated_at_utc=_NOW,
    )
    upd = await repo.upsert(revised)
    assert upd.is_ok
    assert upd.unwrap().id == sp.id
    assert upd.unwrap().commodity_type is CommodityType.GAS

    bad = ServicePoint(
        id=generate_id(EnergyIdPrefix.SERVICE_POINT),
        service_point_code=f"SP-FK-{generate_id(EnergyIdPrefix.SERVICE_POINT)[-8:]}",
        source_connection_id="ig_con_nonexistent_fk",
        updated_at_utc=_NOW,
    )
    fk_res = await repo.upsert(bad)
    assert fk_res.is_err
    assert fk_res.unwrap_err().code == "INVALID_LINEAGE_REFERENCE"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_meter_hes_binding_repository_upserts_and_queries_by_hes(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterHesBindingRepository(db_session)
    serial = f"MTR-BND-{generate_id(EnergyIdPrefix.METER_HES_BINDING)[-8:]}"
    ep_key = f"ep-{generate_id(EnergyIdPrefix.METER_HES_BINDING)[-6:]}"
    binding = MeterHesBinding(
        id=generate_id(EnergyIdPrefix.METER_HES_BINDING),
        meter_serial=serial,
        hes_vendor="landis_gyr",
        hes_endpoint_key=ep_key,
        hes_device_id="LG-DEV-01",
        protocol=HesProtocol.REST,
        updated_at_utc=_NOW,
    )
    assert (await repo.upsert(binding)).is_ok
    assert (await repo.get_by_serial(serial)) == binding
    by_serials = await repo.get_by_serials([serial, "  ", "MISSING"])
    assert set(by_serials.keys()) == {serial}

    listed = await repo.list_by_hes("landis_gyr", ep_key, limit=10)
    assert [b.meter_serial for b in listed] == [serial]
    listed_after = await repo.list_by_hes("landis_gyr", ep_key, limit=10, after_id=binding.id)
    assert listed_after == ()

    with pytest.raises(ValueError, match="limit must be an integer"):
        await repo.list_by_hes("landis_gyr", limit=0)

    revised = MeterHesBinding(
        id=generate_id(EnergyIdPrefix.METER_HES_BINDING),
        meter_serial=serial,
        hes_vendor="itron",
        hes_endpoint_key=ep_key,
        hes_device_id="ITR-DEV-99",
        protocol=HesProtocol.SOAP,
        updated_at_utc=_NOW,
    )
    upd = await repo.upsert(revised)
    assert upd.is_ok
    assert upd.unwrap().hes_vendor == "itron"

    bad = MeterHesBinding(
        id=generate_id(EnergyIdPrefix.METER_HES_BINDING),
        meter_serial=f"MTR-FK-{generate_id(EnergyIdPrefix.METER_HES_BINDING)[-8:]}",
        hes_vendor="zonos",
        hes_endpoint_key="zonos-1",
        hes_device_id="ZON-DEV-01",
        source_connection_id="ig_con_nonexistent_fk",
        updated_at_utc=_NOW,
    )
    fk_res = await repo.upsert(bad)
    assert fk_res.is_err
    assert fk_res.unwrap_err().code == "INVALID_LINEAGE_REFERENCE"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_grid_topology_repository_inserts_updates_and_reads(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyGridTopologyRepository(db_session)
    sp_code = f"SP-TOP-{generate_id(EnergyIdPrefix.GRID_TOPOLOGY)[-8:]}"
    topo = GridTopology(
        id=generate_id(EnergyIdPrefix.GRID_TOPOLOGY),
        service_point_code=sp_code,
        substation_id="SUB-01",
        feeder_id="FDR-01",
        transformer_id="TX-01",
        phase_configuration=PhaseConfiguration.ABC,
        updated_at_utc=_NOW,
    )
    assert (await repo.upsert(topo)).is_ok
    assert (await repo.get_by_service_point_code(sp_code)) == topo
    assert await repo.get_by_service_point_code("SP-UNKNOWN") is None

    revised = GridTopology(
        id=generate_id(EnergyIdPrefix.GRID_TOPOLOGY),
        service_point_code=sp_code,
        substation_id="SUB-02",
        feeder_id="FDR-02",
        transformer_id="TX-02",
        phase_configuration=PhaseConfiguration.A,
        updated_at_utc=_NOW,
    )
    upd = await repo.upsert(revised)
    assert upd.is_ok
    assert upd.unwrap().id == topo.id
    assert upd.unwrap().phase_configuration is PhaseConfiguration.A

    bad = GridTopology(
        id=generate_id(EnergyIdPrefix.GRID_TOPOLOGY),
        service_point_code=f"SP-FK-{generate_id(EnergyIdPrefix.GRID_TOPOLOGY)[-8:]}",
        source_connection_id="ig_con_nonexistent_fk",
        updated_at_utc=_NOW,
    )
    fk_res = await repo.upsert(bad)
    assert fk_res.is_err
    assert fk_res.unwrap_err().code == "INVALID_LINEAGE_REFERENCE"
