# 03 — High-Volume AMI Columnar Engine, DST Normalization & Pre-VEE Quarantine

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Packages:** `solutions/energy/ami` (`energy_ami` — 100% source- & sink-agnostic Polars + PyArrow engine, coalescer, and hexagonal AMI ports) + `platform/storage` (`storage` — pure `ObjectStoragePort`, native PyArrow C++ `StorageCodec`, `ClaimCheckRouter`, and `storage.adapters` `obstore`/POSIX adapters) + `solutions/energy/connectors` (`energy_connectors` — concrete vendor parsers, Parquet/PyIceberg/ClickHouse sinks, and read-only DuckDB query adapter)  
**Scale Target:** 10M Smart Meters × 96 15-min Intervals = **~960M–1B Rows/Day** with Bounded Worker Memory (<2 GB RAM per worker)

---

## 1. Architectural Law: Zero Row-by-Row ORM Loops for AMI Telemetry

At utility scale, a single morning SFTP drop from Landis+Gyr or Itron can contain **10M–50M interval readings (500 MB–2 GB XML/CSV)**.

* **Prohibited:** Loading entire XML trees into Python `dict` lists, iterating row-by-row in Python `for` loops, or running per-row PostgreSQL `INSERT`s.
* **Mandated:** **Streaming S3 → Rust-backed Vectorized Compute (Polars / PyArrow / DuckDB) → Partitioned S3 Silver Parquet + Quarantine Parquet**, recording only **1 summary `BatchManifest` row** in PostgreSQL per batch.

---

## 2. End-to-End Bronze → Silver Pipeline Flow

```mermaid
sequenceDiagram
    participant HES as HES Vendor<br/>(Landis / Itron / Siemens)
    participant SFTP as SFTPGo / Managed SFTP<br/>-> Bronze Object Storage
    participant Bronze as Bronze Object Store<br/>(S3 / MinIO WORM)
    participant Temp as Temporal Activity<br/>(ami-bulk queue)
    participant Polars as energy_ami<br/>(Polars + PyArrow Engine)
    participant Snap as Asset Snapshot<br/>(SCD-2 Parquet on S3/MinIO)
    participant PG as PostgreSQL 16<br/>(BatchManifest Only)
    participant Silver as SilverReadingsSinkPort<br/>(Iceberg REST / ClickHouse) + Quarantine

    HES->>SFTP: Drop 500 MB CMEP / MultiSpeak XML / ZONOS JSON
    SFTP->>Bronze: Write untouched raw bytes + compute sha256
    Bronze-->>Temp: Webhook / Kafka object event triggers AmiBatchIngestWorkflow
    Temp->>PG: Insert BatchManifest (status=RECEIVED, bronze_sha256)
    Note over Temp,PG: Duplicate sha256 -> Idempotent skip!
    Temp->>Polars: ProcessBronzeBatch(batch_id, bronze_s3_uri, ingest_context)
    Polars->>Bronze: Stream raw file in 250K-row Arrow RecordBatches
    Polars->>Snap: Load compact SCD-2 meter_assets_snapshot (Zero Postgres IOPS!)
    Polars->>Polars: 1. Parse vendor format (CMEP / MultiSpeak XML / ZONOS OBIS / EnergyIP)<br/>2. SCD-2 range join on measured_at_utc (handles meter swaps accurately)<br/>3. UTC + Meter IANA TZ + DST 23h/25h + capturedAt vs measuredAt<br/>4. OBIS->ReadingKind + tariff_tier + Unit/Multiplier + Rollover<br/>5. Dedup by (meter_serial, profile_type, obis_code, measured_at_utc) KEEP highest revision<br/>6. Vectorized Pre-VEE split (Valid vs Quarantine)
    Polars->>Silver: Commit Arrow batches via SilverReadingsSinkPort (ACID Iceberg / ClickHouse ArrowStream)
    Polars->>Silver: Write silver/quarantine/.../quarantine.parquet (if >0 bad rows)
    Polars-->>Temp: Return BatchReconciliationReport (counts + Iceberg snapshot_id / URIs)
    Temp->>PG: Update BatchManifest (status=NORMALIZED, zero-loss CHECK verified)
```

---

## 3. Vendor Parser Architecture (Streaming & Memory-Bounded)

Every concrete vendor parser in `solutions/energy/connectors` (`energy_connectors.parsers`) implements the pure hexagonal protocol declared in `solutions/energy/ami` (`energy_ami.ports.parsers`) and registers into `VendorParserRegistry` (Open-Closed Principle):

```python
@dataclass(frozen=True)
class BatchIngestContext:
    """Envelope metadata carried alongside raw bytes (handles payloads like ZONOS that omit meter_serial)."""

    batch_id: str
    hes_vendor: HesVendor | str
    hes_endpoint_key: str
    source_filename: str
    default_meter_serial: str | None = None    # From HTTP request / SFTP filename when omitted in body
    default_profile_type: ProfileType = ProfileType.INTERVAL_LOAD
    correlation_id: str | None = None


class AmiVendorParserPort(Protocol):
    """Streams raw Bronze bytes into uniform PyArrow RecordBatches (never loads full file in RAM)."""

    @property
    def vendor_key(self) -> str: ...

    def parse_stream(
        self,
        stream: BinaryIO,
        context: BatchIngestContext,
        *,
        chunk_size: int = 50_000,
    ) -> Result[Iterator[pa.RecordBatch], DomainError]: ...
```

| HES Vendor | Native Wire Format | Streaming Strategy |
| :--- | :--- | :--- |
| **Landis+Gyr Gridstream** | CMEP CSV / Delimited Interval CSV | Polars `scan_csv` / chunked Arrow CSV reader (multi-threaded Rust parser, ~3M rows/sec per core). |
| **Itron OpenWay / Riva** | MultiSpeak XML / IEC 61968-9 CIM XML | `lxml.etree.iterparse(..., events=("end",), tag=...)` with immediate `elem.clear()` + ancestor cleanup, flushing Arrow `RecordBatch` every 250K rows (<120 MB RAM even on 2 GB XML). |
| **ZONOS HES** | JSON Billing & Load Profiles with DLMS/COSEM OBIS (`ZONOS_DBRead_SchemaforProfiles`) | Streaming `ijson` / chunked Polars JSON unnesting `value[].meteredValues[]`, preserving `capturedAt` vs `measuredAt`, `registerId` OBIS, `tariff_tier`, `statusWord`, `readingReason`, `dataSource`, and `revision`. |
| **Siemens EnergyIP** | EnergyIP XML / NDJSON | Streaming `iterparse` (XML) or Polars `scan_ndjson` (NDJSON). |
| **Sensus FlexNet** | Fixed-width / CSV / CMEP | Polars vectorized reader + CMEP code mapping table. |

---

## 4. Real Utility Normalization Edge Cases (Deterministic & Pure)

All normalization rules execute as vectorized Polars expressions (`energy_ami.vee`) — zero magic strings, 100% unit-tested without mocks:

### 4.1 Timezone & Daylight Saving Time (23-Hour & 25-Hour Days)
* **Spring Forward (23-hour day, e.g., 02:00–02:59 does not exist in `America/Chicago`):**
  * Any raw timestamp claiming a non-existent local time is quarantined as `INVALID_TIMESTAMP`.
* **Fall Back (25-hour day, e.g., 01:00–01:59 occurs TWICE — CDT `-05:00` and CST `-06:00`):**
  * If raw payload carries explicit UTC offset or CMEP DST fold indicator (`D`/`S`), Polars maps both hours cleanly to distinct `interval_start_utc` instants and tags `is_dst_transition=True`, `quality_flag=DST_AMBIGUOUS_RESOLVED`.
  * If raw payload omits offset during an ambiguous hour, **never silently guess or overwrite the first hour** — quarantine with `AMBIGUOUS_DST_MISSING_OFFSET` unless the utility's explicit policy enables ordered fold inference (`first occurrence = DST, second = Standard`).

### 4.2 Units, Multipliers, Solar Bi-Directional & Register Rollovers
1. **Unit Normalization:** Convert `Wh → kWh` (`÷ 1000`), `MWh → kWh` (`× 1000`), `VARh → kVARh` (`÷ 1000`) into canonical base units.
2. **CT/PT Transformer Multipliers:** Join distinct `meter_serial` against `meter_assets.multiplier` (e.g., commercial 40× CT meter) when raw HES payload reports unscaled dial readings.
3. **Solar / Distributed Energy Resources (DER):** Never reject negative net flow on `is_solar_bidirectional=True` meters; split cleanly into `KWH_DELIVERED` and `KWH_RECEIVED` channels. Reject negative consumption on standard unidirectional meters (`NEGATIVE_CONSUMPTION_VALUE`).
4. **Register Rollovers (5-digit / 6-digit dials):** When cumulative register wraps from `99998` to `00012`, compute delta as `(10**register_digits - prev) + curr` and tag `REGISTER_ROLLOVER_ADJUSTED`.

### 4.3 DLMS/COSEM OBIS Mapping, Revisions & Idempotent Deduplication
* **OBIS Registry Mapping:** Maps DLMS OBIS codes (`1-0:1.8.0*255`..`1.8.8*255` → `ACTIVE_ENERGY_IMPORT` + `tariff_tier = 0..8`; `1-0:9.8.x*255` → `APPARENT_ENERGY_IMPORT`; `1-0:1.6.0*255` → `MAX_DEMAND_ACTIVE`; `1-0:13.0.0*255` → `POWER_FACTOR`) while preserving the verbatim `obis_code` and `captured_at_utc` vs `measured_at_utc` distinction.
* **Revision-Aware Deduplication:** Deduplicate within-batch and across Iceberg snapshots on `(meter_serial, profile_type, obis_code, measured_at_utc)` keeping the highest `revision`, then highest `quality_flag` precedence (`VALIDATED > ESTIMATED > RAW_UNVALIDATED`), then latest arrival timestamp.
* Track `duplicate_row_count` explicitly so reconciliation remains mathematically exact.

---

## 5. Swappable Silver/Gold Storage Ports (Apache Iceberg Default, ClickHouse Drop-In)

`solutions/energy/ami` (`energy_ami`) NEVER imports `pyiceberg`, `duckdb`, `obstore`, `storage.adapters`, `httpx`, `http_client`, `sftp`, or vendor parsers. All normalized Arrow tables flow through narrow async hexagonal ports in `energy_ami.ports.sinks`, while concrete sink and query adapters live in `solutions/energy/connectors` (`energy_connectors.sinks`):

```python
class SilverReadingsSinkPort(Protocol):
    """Pluggable columnar sink accepting canonical Arrow tables."""

    @property
    def sink_name(self) -> str: ...

    async def write_silver(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[SilverCommitReceipt, DomainError]: ...

    async def write_quarantine(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[str | None, DomainError]: ...


class SilverReadingsQueryPort(Protocol):
    """Pluggable read-only analytical query port over Silver & Quarantine Parquet datasets."""

    async def query_silver(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: SilverQueryFilter,
    ) -> Result[pa.Table, DomainError]: ...

    async def query_quarantine(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: QuarantineQueryFilter,
    ) -> Result[pa.Table, DomainError]: ...

    async def fetch_raw_bronze_snippet(
        self,
        *,
        bronze_uri: str,
        raw_byte_offset: int,
        raw_byte_length: int,
    ) -> Result[str, DomainError]: ...
```

| Adapter (`energy_connectors.sinks`) | When to Plug In | How It Integrates |
| :--- | :--- | :--- |
| **`ParquetSilverSink`** | Local/lightweight cells & Quarantine companion sink | Writes partitioned ZSTD Parquet objects via `ObjectStoragePort`. |
| **`IcebergRestSilverSink` (Default)** | Every utility (cheap ACID 7-year Silver lakehouse on S3/MinIO via **Iceberg REST Catalog / Polaris**) | `pyiceberg` ACID `Table.append` with `integrena.batch_id` snapshot idempotency + daily Temporal compaction (`rewrite_data_files`) & snapshot expiry. Queried by **`DuckDbSilverQueryAdapter`** in `apps/api`. |
| **`ClickHouseSilverSink` (Optional Swap / Dual-Sink)** | Utilities needing **sub-50ms interactive time-series serving** (live Customer Portal usage graphs, instant multi-year meter drill-downs, real-time feeder rollups) | Streams chunked Arrow IPC directly via `ArrowStreamTransportPort` (`ClickHouseHttpAdapter` with `insert_deduplication_token`) into `ReplacingMergeTree(revision)`! |
| **`CompositeSilverSink` (Recommended for Large IOUs)** | Best of both worlds | Writes Silver once to **S3 Iceberg** (cheap 7-year regulatory archive & Spark/Snowflake interop) **and** streams hot 13–24 month retention to **ClickHouse**, with automatic Parquet-only compensating rollback on partial failure. |

---

## 6. Quarantine-and-Continue Engine (Zero Silent Drops)

> **Utility Law:** Never fail a 1,000,000-row billing batch because 14 meters have corrupt XML or missing asset registrations.

1. **Vectorized Partition:** Polars evaluates all Pre-VEE rules in a single pass, attaching a nullable `quarantine_reason` column.
2. **Valid Stream (`quarantine_reason IS NULL`):** Written immediately to `s3://.../silver/intervals/.../part-0000.parquet` (ZSTD compressed) and passed forward to MDM/OMS delivery.
3. **Quarantine Stream (`quarantine_reason IS NOT NULL`):** Written to `s3://.../silver/quarantine/.../quarantine.parquet` containing:
   * `source_batch_id`, `raw_record_index`, `meter_serial`, `raw_timestamp`, `raw_value`, `quarantine_reason`, `raw_snippet`
4. **Zero-Loss Mathematical Proof:**
   ```text
   raw_row_count == valid_row_count + quarantined_row_count + duplicate_row_count
   ```
   Verified in Python **and** enforced by PostgreSQL `CHECK` constraint (`ck_batch_zero_loss`) on `batch_manifests`. If counts ever disagree, the batch fails loudly before any downstream delivery occurs.

5. **Quarantine Replay Loop:** When Operations resolves root causes (e.g., syncs 14 missing `MeterAsset` rows from CIS or corrects a bad timezone), clicking **Reprocess Quarantine** in the Energy Ops Cockpit runs `ReprocessQuarantineWorkflow`, re-validating only `quarantine.parquet`, writing newly valid rows to a child Silver Parquet file, and delivering them to MDM with full lineage back to the original `source_batch_id`.

---

## 7. Performance & Sizing Benchmarks (Target Envelope)

| Metric | Target (Single 4 vCPU / 8 GB RAM `ami-bulk` K8s Pod) |
| :--- | :--- |
| **CMEP / CSV Throughput** | ≥ 1,000,000 intervals / 12 seconds (~85K–250K rows/sec end-to-end incl. S3 I/O) |
| **MultiSpeak XML Throughput** | ≥ 1,000,000 intervals / 35 seconds (streaming `lxml.iterparse` → Arrow → Polars) |
| **Peak Worker RSS Memory** | ≤ 1.8 GB on a 2 GB input file (250K-row streaming Arrow batch ceiling) |
| **Horizontal Scale (10M Meters / 1B Rows/Day)** | 10–16 parallel `ami-bulk` tasks clear a full 1B-row daily utility load in <20 minutes |
