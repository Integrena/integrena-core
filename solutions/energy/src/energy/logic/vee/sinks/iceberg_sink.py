"""Apache Iceberg Silver sink powered by real PyIceberg (Avro manifests + ACID snapshots)."""

from __future__ import annotations

import asyncio
import contextlib
import threading
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable

import pyarrow as pa
import structlog
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import (
    CommitFailedException,
    CommitStateUnknownException,
    NamespaceAlreadyExistsError,
    NoSuchNamespaceError,
    NoSuchTableError,
    RESTError,
    TableAlreadyExistsError,
    ValidationError,
)
from pyiceberg.table import Table as IcebergTable

from energy.logic.vee.ports.sinks import QuarantineSinkPort
from energy.logic.vee.ports.storage import (
    BatchIngestContext,
    SilverCommitReceipt,
)
from energy.logic.vee.schemas.arrow_schemas import SILVER_READINGS_SCHEMA
from seedwork import DomainError, Result, UpstreamFailureError

logger = structlog.get_logger(__name__)


@runtime_checkable
class _DisposableEngine(Protocol):
    def dispose(self) -> None: ...


@runtime_checkable
class _CatalogWithEngine(Protocol):
    @property
    def engine(self) -> _DisposableEngine: ...


@dataclass(frozen=True)
class IcebergRestConfig:
    """Immutable configuration for a PyIceberg REST Catalog (Apache Polaris, Lakekeeper, Tabular)."""

    catalog_url: str
    namespace: str = "ami_silver"
    table_name: str = "canonical_meter_readings"
    catalog_name: str = "integrena_rest"
    warehouse: str | None = None
    bearer_token: str | None = field(default=None, repr=False)
    extra_properties: tuple[tuple[str, str], ...] = ()

    def to_catalog_properties(self) -> dict[str, str]:
        props: dict[str, str] = {
            "type": "rest",
            "uri": self.catalog_url.rstrip("/"),
        }
        if self.warehouse:
            props["warehouse"] = self.warehouse
        if self.bearer_token:
            props["token"] = self.bearer_token
        for key, value in self.extra_properties:
            props[key] = value
        return props


class IcebergCatalogFactoryPort(Protocol):
    """Factory protocol returning an initialized PyIceberg Catalog instance."""

    def load(self) -> Catalog: ...


class _RestCatalogFactory:
    def __init__(self, config: IcebergRestConfig) -> None:
        self._config = config

    def load(self) -> Catalog:
        return load_catalog(
            self._config.catalog_name,
            **self._config.to_catalog_properties(),
        )


def _find_existing_batch_snapshot_id(
    iceberg_table: IcebergTable,
    batch_id: str,
) -> int | None:
    """Return existing snapshot_id if ``batch_id`` was already committed to this Iceberg table."""
    for snap in reversed(list(iceberg_table.snapshots())):
        summary = snap.summary
        if (
            summary is not None
            and summary.additional_properties.get("integrena.batch_id") == batch_id
        ):
            return int(snap.snapshot_id)
    return None


class IcebergRestSilverSink:
    """Spec-compliant Apache Iceberg Silver sink powered by PyIceberg.

    Appends Arrow tables via ``Table.append(table)`` (generating real Avro manifest-lists,
    Avro manifests, Parquet data files, and ACID snapshots readable by Spark, DuckDB, Trino,
    and PyIceberg) with thread-safe catalog initialization, snapshot batch_id idempotency,
    and injected ``QuarantineSinkPort`` (zero adapter-to-adapter coupling).
    """

    def __init__(
        self,
        *,
        quarantine_sink: QuarantineSinkPort,
        config: IcebergRestConfig,
        catalog: Catalog | None = None,
        catalog_factory: IcebergCatalogFactoryPort | None = None,
    ) -> None:
        self._quarantine_sink = quarantine_sink
        self._config = config
        self._catalog = catalog
        self._catalog_factory: IcebergCatalogFactoryPort = catalog_factory or _RestCatalogFactory(
            config
        )
        self._catalog_lock = threading.Lock()

    @property
    def sink_name(self) -> str:
        return "iceberg_rest"

    def close(self) -> None:
        """Dispose underlying catalog resources (e.g., SQLAlchemy engine on SqlCatalog)."""
        with self._catalog_lock:
            catalog = self._catalog
            self._catalog = None
        if catalog is not None and isinstance(catalog, _CatalogWithEngine):
            catalog.engine.dispose()

    def _get_or_create_table_sync(self) -> IcebergTable:
        with self._catalog_lock:
            if self._catalog is None:
                self._catalog = self._catalog_factory.load()
            catalog = self._catalog

            table_identifier = (self._config.namespace, self._config.table_name)
            with contextlib.suppress(NamespaceAlreadyExistsError):
                catalog.create_namespace_if_not_exists(self._config.namespace)

            try:
                return catalog.create_table_if_not_exists(
                    table_identifier,
                    schema=SILVER_READINGS_SCHEMA,
                )
            except TableAlreadyExistsError:
                return catalog.load_table(table_identifier)

    def _append_sync(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> tuple[str, str]:
        iceberg_table = self._get_or_create_table_sync()
        existing_snap_id = _find_existing_batch_snapshot_id(iceberg_table, context.batch_id)
        if existing_snap_id is not None:
            logger.info(
                "iceberg_silver_batch_already_committed",
                batch_id=context.batch_id,
                snapshot_id=existing_snap_id,
                table_location=iceberg_table.location(),
            )
            return f"iceberg_snap:{existing_snap_id}", iceberg_table.location()

        iceberg_table.append(
            table,
            snapshot_properties={
                "integrena.batch_id": context.batch_id,
                "integrena.hes_vendor": str(context.hes_vendor),
                "integrena.hes_endpoint_key": context.hes_endpoint_key,
            },
        )
        current_snap = iceberg_table.current_snapshot()
        snap_id = str(current_snap.snapshot_id) if current_snap is not None else "unknown"
        return f"iceberg_snap:{snap_id}", iceberg_table.location()

    async def write_silver(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[SilverCommitReceipt, DomainError]:
        if table.num_rows == 0:
            return Result.ok(
                SilverCommitReceipt(
                    batch_id=context.batch_id,
                    sink_name=self.sink_name,
                    committed_rows=0,
                    snapshot_ref="iceberg_noop:empty",
                    silver_uri=None,
                )
            )

        try:
            snapshot_ref, table_location = await asyncio.to_thread(
                self._append_sync,
                table,
                context,
            )
        except (
            RESTError,
            CommitFailedException,
            CommitStateUnknownException,
            ValidationError,
            NamespaceAlreadyExistsError,
            TableAlreadyExistsError,
            NoSuchNamespaceError,
            NoSuchTableError,
            pa.ArrowException,
            OSError,
            ValueError,
            RuntimeError,
        ) as exc:
            logger.exception(
                "iceberg_silver_commit_failed",
                batch_id=context.batch_id,
                namespace=self._config.namespace,
                table_name=self._config.table_name,
            )
            return Result.fail(
                UpstreamFailureError(
                    code="ICEBERG_CATALOG_COMMIT_FAILED",
                    message=(
                        f"Iceberg catalog commit failed for batch '{context.batch_id}': {exc}"
                    ),
                    remediation_hint=(
                        "Verify Apache Iceberg REST / Polaris endpoint connectivity, "
                        "warehouse storage permissions, and table schema."
                    ),
                )
            )

        logger.info(
            "iceberg_silver_committed",
            batch_id=context.batch_id,
            snapshot_ref=snapshot_ref,
            table_location=table_location,
            committed_rows=table.num_rows,
        )
        return Result.ok(
            SilverCommitReceipt(
                batch_id=context.batch_id,
                sink_name=self.sink_name,
                committed_rows=table.num_rows,
                snapshot_ref=snapshot_ref,
                silver_uri=table_location,
            )
        )

    async def write_quarantine(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[str | None, DomainError]:
        return await self._quarantine_sink.write_quarantine(table, context)
