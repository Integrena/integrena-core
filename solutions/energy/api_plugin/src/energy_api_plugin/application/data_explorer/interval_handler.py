"""Silver Parquet Data Explorer handler for Interval Readings."""

from __future__ import annotations

import structlog

from energy_ami import SilverQueryFilter
from energy_api_plugin.application.data_explorer.dtos import (
    CanonicalEntitySpec,
    DataRecordFieldDto,
    DataRecordRowDto,
)
from energy_api_plugin.application.data_explorer.registry import EntityListContext, EntityListPage
from energy_api_plugin.application.data_explorer.serializers import to_json_scalar
from energy_api_plugin.application.data_explorer.specs import INTERVAL_READINGS_SPEC
from energy_api_plugin.ports import RecordDetailSnapshot
from energy_canonical import ConnectionCategory
from http_api import PiiVisibilityMode
from seedwork import DomainError, JsonValue, Result

logger = structlog.get_logger(__name__)

MAX_SILVER_BATCH_SCAN = 500


class IntervalReadingEntityHandler:
    """Data Explorer handler backed by Silver Parquet files via SilverReadingsQueryPort."""

    @property
    def spec(self) -> CanonicalEntitySpec:
        return INTERVAL_READINGS_SPEC

    @property
    def supports_detail(self) -> bool:
        return False

    async def list_records(self, ctx: EntityListContext) -> Result[EntityListPage, DomainError]:
        if ctx.silver_query is None:
            return Result.ok(EntityListPage(total_count=0, rows=()))
        requested_vendor = (
            ctx.hes_vendor.strip().lower() if ctx.hes_vendor and ctx.hes_vendor.strip() else None
        )
        clean_conn_id = (
            ctx.connection_id.strip() if ctx.connection_id and ctx.connection_id.strip() else None
        )
        if clean_conn_id is not None:
            if ctx.connection_repo is None:
                return Result.ok(EntityListPage(total_count=0, rows=()))
            conn = await ctx.connection_repo.get_by_id(clean_conn_id)
            if conn is None:
                return Result.ok(EntityListPage(total_count=0, rows=()))
            conn_vendor = conn.vendor.strip().lower()
            if (
                conn.category == ConnectionCategory.HES
                and requested_vendor is not None
                and requested_vendor != conn_vendor
            ):
                return Result.ok(EntityListPage(total_count=0, rows=()))
        silver_batches = await ctx.ops_store.list_silver_batches(
            hes_vendor=requested_vendor,
            batch_id=ctx.batch_id.strip() if ctx.batch_id and ctx.batch_id.strip() else None,
            source_connection_id=clean_conn_id,
            limit=MAX_SILVER_BATCH_SCAN,
            offset=0,
        )
        if silver_batches.total_count > MAX_SILVER_BATCH_SCAN:
            logger.warning(
                "silver_batch_scan_truncated",
                total_batches=silver_batches.total_count,
                scan_limit=MAX_SILVER_BATCH_SCAN,
                hes_vendor=requested_vendor,
                connection_id=clean_conn_id,
            )
        silver_uris = tuple(b.silver_uri for b in silver_batches.items if b.silver_uri)
        if not silver_uris:
            return Result.ok(EntityListPage(total_count=0, rows=()))
        silver_res = await ctx.silver_query.query_silver_page(
            silver_uris,
            SilverQueryFilter(
                meter_serial=ctx.query.strip() if ctx.query and ctx.query.strip() else None,
                obis_code=ctx.obis_code.strip()
                if ctx.obis_code and ctx.obis_code.strip()
                else None,
                source_batch_id=ctx.batch_id.strip()
                if ctx.batch_id and ctx.batch_id.strip()
                else None,
                limit=ctx.safe_limit,
                offset=ctx.safe_offset,
            ),
        )
        if silver_res.is_err:
            return Result.fail(silver_res.unwrap_err())
        silver_page = silver_res.unwrap()
        raw_rows = silver_page.table.to_pylist()
        serialized_rows: list[DataRecordRowDto] = []
        for idx, raw_row in enumerate(raw_rows):
            pairs: list[tuple[str, JsonValue]] = [
                (col.key, to_json_scalar(raw_row.get(col.key))) for col in self.spec.columns
            ]
            row_discriminator = (
                raw_row.get("raw_byte_offset")
                if raw_row.get("raw_byte_offset") is not None
                else to_json_scalar(raw_row.get("measured_at_utc"))
            )
            pairs.append(
                (
                    "id",
                    f"{raw_row.get('source_batch_id', 'bat')}:{raw_row.get('meter_serial', 'mtr')}:{row_discriminator}:{raw_row.get('obis_code', idx)}",
                )
            )
            serialized_rows.append(
                DataRecordRowDto(fields=tuple(DataRecordFieldDto(key=k, value=v) for k, v in pairs))
            )
        return Result.ok(
            EntityListPage(total_count=silver_page.total_count, rows=tuple(serialized_rows))
        )

    def serialize_detail(
        self,
        snapshot: RecordDetailSnapshot,
        *,
        visibility_mode: PiiVisibilityMode,
    ) -> DataRecordRowDto:
        _ = (snapshot, visibility_mode)
        return DataRecordRowDto(fields=())

    def extract_source_connection_id(self, snapshot: RecordDetailSnapshot) -> str | None:
        _ = snapshot
        return None
