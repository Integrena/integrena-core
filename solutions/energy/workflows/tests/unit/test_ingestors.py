"""Pure unit tests for energy entity record ingestors and field parsing helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import cast

import pytest

from energy_canonical import (
    CommodityType,
    Consumer,
    ConsumerRepositoryPort,
    GridTopology,
    GridTopologyRepositoryPort,
    Premise,
    PremiseRepositoryPort,
    PremiseType,
    ServiceOrder,
    ServiceOrderRepositoryPort,
    ServiceOrderStatus,
    ServiceOrderType,
    ServicePoint,
    ServicePointRepositoryPort,
    WorkOrder,
    WorkOrderRepositoryPort,
)
from energy_workflows.activities.ingestors import (
    ConsumerRecordIngestor,
    GridTopologyRecordIngestor,
    PremiseRecordIngestor,
    ServiceOrderRecordIngestor,
    ServicePointRecordIngestor,
    WorkOrderRecordIngestor,
)
from energy_workflows.activities.ingestors.base import (
    parse_bool_result,
    parse_datetime,
    parse_decimal,
    parse_int_result,
    parse_optional_datetime_result,
    parse_optional_decimal,
    parse_optional_strenum,
    parse_optional_strenum_result,
    parse_strenum,
    parse_strenum_result,
)
from seedwork import ConflictError, DomainError, Result

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


def _db_err() -> DomainError:
    return ConflictError(
        code="DB_UPSERT_FAILED",
        message="Simulated repository upsert failure.",
        remediation_hint="Retry.",
    )


class _FailingConsumerRepo:
    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        _ = consumer_id
        return None

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        _ = account_number
        return None

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]:
        _ = account_numbers
        return {}

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        _ = consumer
        return Result.fail(_db_err())


class _FailingPremiseRepo:
    async def get_by_id(self, premise_id: str) -> Premise | None:
        _ = premise_id
        return None

    async def get_by_code(self, premise_code: str) -> Premise | None:
        _ = premise_code
        return None

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]:
        _ = premise
        return Result.fail(_db_err())


class _FailingServicePointRepo:
    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        _ = service_point_id
        return None

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        _ = service_point_code
        return None

    async def get_by_codes(self, service_point_codes: Sequence[str]) -> Mapping[str, ServicePoint]:
        _ = service_point_codes
        return {}

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        _ = service_point
        return Result.fail(_db_err())


class _FailingGridTopologyRepo:
    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
        _ = service_point_code
        return None

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]:
        _ = topology
        return Result.fail(_db_err())


class _FailingServiceOrderRepo:
    async def get_by_id(self, order_id: str) -> ServiceOrder | None:
        _ = order_id
        return None

    async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None:
        _ = external_order_id
        return None

    async def upsert(self, order: ServiceOrder) -> Result[ServiceOrder, DomainError]:
        _ = order
        return Result.fail(_db_err())


class _FailingWorkOrderRepo:
    async def get_by_id(self, work_order_id: str) -> WorkOrder | None:
        _ = work_order_id
        return None

    async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None:
        _ = external_work_order_id
        return None

    async def upsert(self, order: WorkOrder) -> Result[WorkOrder, DomainError]:
        _ = order
        return Result.fail(_db_err())


@pytest.mark.unit
def test_parse_decimal_handles_invalid_inputs() -> None:
    default = Decimal("1.5")
    assert parse_decimal(float("nan"), default) == default
    assert parse_decimal("not-a-number", default) == default
    assert parse_decimal("Infinity", default) == default
    assert parse_decimal(True, default) == default
    assert parse_decimal("42.25", default) == Decimal("42.25")
    assert parse_decimal(10, default) == Decimal("10")


@pytest.mark.unit
def test_parse_optional_decimal_validates_strictly() -> None:
    assert parse_optional_decimal(None, field_name="lat").unwrap() is None
    assert parse_optional_decimal("   ", field_name="lat").unwrap() is None
    assert parse_optional_decimal(True, field_name="lat").is_err
    assert parse_optional_decimal("abc", field_name="lat").is_err
    assert parse_optional_decimal("NaN", field_name="lat").is_err
    assert parse_optional_decimal(Decimal("37.77"), field_name="lat").unwrap() == Decimal("37.77")


@pytest.mark.unit
def test_parse_datetime_handles_iso_fallbacks() -> None:
    assert parse_datetime("2026-06-02T03:00:00Z", _NOW) == datetime(2026, 6, 2, 3, 0, tzinfo=UTC)
    assert parse_datetime("2026-06-02T03:00:00", _NOW) == datetime(2026, 6, 2, 3, 0, tzinfo=UTC)
    assert parse_datetime("not-a-date", _NOW) == _NOW
    assert parse_datetime(12345, _NOW) == _NOW


@pytest.mark.unit
def test_parse_optional_datetime_result_rejects_malformed_values() -> None:
    assert parse_optional_datetime_result(None, field_name="ts").unwrap() is None
    assert parse_optional_datetime_result(12345, field_name="ts").is_err
    assert parse_optional_datetime_result("bad-ts", field_name="ts").is_err
    parsed = parse_optional_datetime_result("2026-06-02T04:00:00", field_name="ts").unwrap()
    assert parsed == datetime(2026, 6, 2, 4, 0, tzinfo=UTC)


@pytest.mark.unit
def test_parse_strenum_helpers_handle_aliases_defaults() -> None:
    aliases = {"CONNECT": ServiceOrderType.REMOTE_CONNECT}
    assert parse_strenum(
        "connect", ServiceOrderType, ServiceOrderType.METER_SWAP, aliases=aliases
    ) is (ServiceOrderType.REMOTE_CONNECT)
    assert parse_strenum("meter_swap", ServiceOrderType, ServiceOrderType.REMOTE_CONNECT) is (
        ServiceOrderType.METER_SWAP
    )
    assert parse_strenum("unknown", ServiceOrderType, ServiceOrderType.REMOTE_CONNECT) is (
        ServiceOrderType.REMOTE_CONNECT
    )
    assert parse_strenum_result(
        123, ServiceOrderType, ServiceOrderType.REMOTE_CONNECT, field_name="ot"
    ).is_err
    assert parse_strenum_result(
        "bad", ServiceOrderType, ServiceOrderType.REMOTE_CONNECT, field_name="ot"
    ).is_err
    assert (
        parse_strenum_result(
            "connect",
            ServiceOrderType,
            ServiceOrderType.METER_SWAP,
            field_name="ot",
            aliases=aliases,
        ).unwrap()
        is ServiceOrderType.REMOTE_CONNECT
    )


@pytest.mark.unit
def test_parse_optional_strenum_helpers_validate_values() -> None:
    assert parse_optional_strenum("residential", PremiseType) is PremiseType.RESIDENTIAL
    assert parse_optional_strenum("unknown", PremiseType) is None
    assert parse_optional_strenum(None, PremiseType) is None

    assert parse_optional_strenum_result(None, PremiseType, field_name="pt").unwrap() is None
    assert parse_optional_strenum_result(99, PremiseType, field_name="pt").is_err
    assert parse_optional_strenum_result("nope", PremiseType, field_name="pt").is_err
    assert (
        parse_optional_strenum_result("COMMERCIAL", PremiseType, field_name="pt").unwrap()
        is PremiseType.COMMERCIAL
    )


@pytest.mark.unit
def test_parse_int_result_validates_strictly() -> None:
    assert parse_int_result(None, 5, field_name="p").unwrap() == 5
    assert parse_int_result(True, 5, field_name="p").is_err
    assert parse_int_result(3, 5, field_name="p").unwrap() == 3
    assert parse_int_result("7", 5, field_name="p").unwrap() == 7
    assert parse_int_result("abc", 5, field_name="p").is_err
    assert parse_int_result(3.14, 5, field_name="p").is_err


@pytest.mark.unit
def test_parse_bool_result_validates_strictly() -> None:
    assert parse_bool_result(None, True, field_name="b").unwrap() is True
    assert parse_bool_result(False, True, field_name="b").unwrap() is False
    assert parse_bool_result("yes", False, field_name="b").unwrap() is True
    assert parse_bool_result("0", True, field_name="b").unwrap() is False
    assert parse_bool_result("maybe", False, field_name="b").is_err
    assert parse_bool_result(42, False, field_name="b").is_err


@pytest.mark.unit
@pytest.mark.asyncio
async def test_consumer_ingestor_rejects_invalid_records() -> None:
    ingestor = ConsumerRecordIngestor(cast("ConsumerRepositoryPort", _FailingConsumerRepo()))
    assert (
        await ingestor.ingest_record(record={}, correlation_id="c1", now_utc=_NOW)
    ).unwrap_err().code == "MISSING_CONSUMER_KEYS"
    assert (
        await ingestor.ingest_record(
            record={
                "account_number": "A-1",
                "full_name": "Alice",
                "effective_from_utc": "not-a-date",
            },
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_TIMESTAMP_VALUE"
    assert (
        await ingestor.ingest_record(
            record={"account_number": "A-1", "full_name": "Alice", "consumer_type": "BOGUS"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_ENUM_VALUE"
    assert (
        await ingestor.ingest_record(
            record={"account_number": "A-1", "full_name": "Alice", "status": "BOGUS"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_ENUM_VALUE"
    assert (
        await ingestor.ingest_record(
            record={"account_number": "A-1", "full_name": "Alice"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "DB_UPSERT_FAILED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_premise_ingestor_rejects_invalid_records() -> None:
    ingestor = PremiseRecordIngestor(cast("PremiseRepositoryPort", _FailingPremiseRepo()))
    assert (
        await ingestor.ingest_record(record={}, correlation_id="c1", now_utc=_NOW)
    ).unwrap_err().code == "MISSING_PREMISE_CODE"
    assert (
        await ingestor.ingest_record(
            record={"premise_code": "P-1", "latitude": "bad"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_DECIMAL_VALUE"
    assert (
        await ingestor.ingest_record(
            record={"premise_code": "P-1", "longitude": "bad"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_DECIMAL_VALUE"
    assert (
        await ingestor.ingest_record(
            record={"premise_code": "P-1", "premise_type": "CASTLE"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_ENUM_VALUE"
    assert (
        await ingestor.ingest_record(
            record={"premise_code": "P-1", "latitude": "999"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_COORDINATES"
    assert (
        await ingestor.ingest_record(
            record={"premise_code": "P-1"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "DB_UPSERT_FAILED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_service_point_ingestor_rejects_invalid_records() -> None:
    ingestor = ServicePointRecordIngestor(
        cast("ServicePointRepositoryPort", _FailingServicePointRepo())
    )
    assert (
        await ingestor.ingest_record(record={}, correlation_id="c1", now_utc=_NOW)
    ).unwrap_err().code == "MISSING_SERVICE_POINT_CODE"
    assert (
        await ingestor.ingest_record(
            record={"service_point_code": "SP-1", "commodity_type": "LAVA"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_ENUM_VALUE"
    assert (
        await ingestor.ingest_record(
            record={"service_point_code": "SP-1", "status": "BROKEN"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_ENUM_VALUE"
    assert (
        await ingestor.ingest_record(
            record={
                "service_point_code": "SP-1",
                "commodity_type": CommodityType.ELECTRIC.value,
            },
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "DB_UPSERT_FAILED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_grid_topology_ingestor_rejects_invalid_records() -> None:
    ingestor = GridTopologyRecordIngestor(
        cast("GridTopologyRepositoryPort", _FailingGridTopologyRepo())
    )
    assert (
        await ingestor.ingest_record(record={}, correlation_id="c1", now_utc=_NOW)
    ).unwrap_err().code == "MISSING_SERVICE_POINT_CODE"
    assert (
        await ingestor.ingest_record(
            record={"service_point_code": "SP-1", "phase_configuration": "INVALID"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_ENUM_VALUE"
    assert (
        await ingestor.ingest_record(
            record={"service_point_code": "SP-1"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "DB_UPSERT_FAILED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_service_order_ingestor_rejects_invalid_records() -> None:
    ingestor = ServiceOrderRecordIngestor(
        cast("ServiceOrderRepositoryPort", _FailingServiceOrderRepo())
    )
    assert (
        await ingestor.ingest_record(
            record={"external_order_id": "SO-1", "service_point_id": "SP-1", "status": "BOGUS"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_ENUM_VALUE"
    assert (
        await ingestor.ingest_record(
            record={
                "external_order_id": "SO-1",
                "service_point_id": "SP-1",
                "requested_at_utc": "bad-ts",
            },
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_TIMESTAMP_VALUE"
    assert (
        await ingestor.ingest_record(
            record={
                "external_order_id": "SO-1",
                "service_point_id": "SP-1",
                "updated_at_utc": "bad-ts",
            },
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_TIMESTAMP_VALUE"
    assert (
        await ingestor.ingest_record(
            record={
                "external_order_id": "SO-1",
                "service_point_id": "SP-1",
                "status": ServiceOrderStatus.COMPLETED.value,
            },
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "DB_UPSERT_FAILED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_work_order_ingestor_rejects_invalid_records() -> None:
    ingestor = WorkOrderRecordIngestor(cast("WorkOrderRepositoryPort", _FailingWorkOrderRepo()))
    assert (
        await ingestor.ingest_record(
            record={
                "external_work_order_id": "WO-1",
                "service_point_id": "SP-1",
                "priority": "not-an-int",
            },
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_INTEGER_VALUE"
    assert (
        await ingestor.ingest_record(
            record={
                "external_work_order_id": "WO-1",
                "service_point_id": "SP-1",
                "created_at_utc": "bad-ts",
            },
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_TIMESTAMP_VALUE"
    assert (
        await ingestor.ingest_record(
            record={
                "external_work_order_id": "WO-1",
                "service_point_id": "SP-1",
                "updated_at_utc": "bad-ts",
            },
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "INVALID_TIMESTAMP_VALUE"
    assert (
        await ingestor.ingest_record(
            record={"external_work_order_id": "WO-1", "service_point_id": "SP-1"},
            correlation_id="c1",
            now_utc=_NOW,
        )
    ).unwrap_err().code == "DB_UPSERT_FAILED"
