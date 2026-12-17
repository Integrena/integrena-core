# 02 — Canonical Domain Model, Medallion Storage & PostgreSQL Schema

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Standard Alignment:** IEC 62056-61 (DLMS/COSEM OBIS), IEC 61968-9 (CIM — Meter Reading & Control) & MultiSpeak  
**Package:** `solutions/energy/canonical` (`energy_canonical`, 100% pure Python + `seedwork`) + `solutions/energy/store` (`energy_store`, Energy PostgreSQL 16 ORM models & repositories) + `platform/{database,audit,connections,delivery_ledger,entity_map,webhooks}` (industry-agnostic async engine & capability persistence) + repo-root `migrations/` (Utility Cell Alembic schema)

---

## 1. Medallion Storage Strategy (ACID Iceberg + Swappable Hot Serving)

Integrena applies the **Medallion Architecture (Bronze → Silver → Gold)** tailored strictly to the physics of each Energy workload — **saving Canonical (Silver) ONCE** as an ACID **Apache Iceberg** single source of truth (no redundant duplicate "Replica" layer) while keeping storage sinks **100% swappable** (e.g., **ClickHouse** for sub-50ms hot time-series serving):

| Workload | Bronze (Immutable Raw) | Silver (Canonical Single Source of Truth) | Egress / Gold (Pluggable) |
| :--- | :--- | :--- | :--- |
| **Bulk AMI Telemetry & Billing Profiles** (100M–1B rows/day) | **Object Storage WORM (S3 / MinIO / ADLS):** untouched vendor files (`CMEP`, `MultiSpeak XML`, `ZONOS JSON`, `CSV`) + `sha256` | **Apache Iceberg REST Catalog (Polaris / Lakekeeper) on S3/MinIO:** ACID IEC 62056 OBIS + 61968-9 canonical tables (`silver.meter_readings`) with revision resolution + **Silver Quarantine Parquet** (`raw == valid + quarantined + duplicates`) | **On-the-fly transform** Silver → MDM Kafka / Object Claim-Check (log receipt in `delivery_ledger`). Optional **Gold** Iceberg rollups **OR** **ClickHouse** hot serving sink via native `ArrowStream` ingest. |
| **Operational Master Data & Grid Events** (Meters, Service Points, Meter Events) | **S3 Archive / Short-TTL Audit Table:** raw inbound JSON/XML payload for replay & regulatory audit | **PostgreSQL 16 Authoritative Tables:** SCD Type-2 `meter_assets` (Meter-to-HES Asset Directory + Transformer/Feeder Topology + Cross-System IDs), `meter_events`, `extraction_jobs`, `extraction_slices` | **On-the-fly transform** Silver → SAP IS-U / OMS / MDM wire format + durable `delivery_ledger` receipt. |

### Why Apache Iceberg (Not Plain S3 Parquet) Is Mandatory for Silver
1. **Revisions & Overlapping Drops:** HES systems (e.g., ZONOS `revision: 0 → 1`, estimated → validated billing profiles) routinely resend updated values for prior timestamps. Iceberg provides ACID commits, deterministic cross-batch deduplication (`ORDER BY revision DESC, quality_precedence DESC`), and snapshot time-travel for regulatory billing audits.
2. **Compaction & Zero Small-File Collapse:** Daily Temporal maintenance jobs run Iceberg `rewrite_data_files` + `expire_snapshots`, preventing 100,000+ small files from degrading query latency.
3. **Zero Engine Lock-In (ClickHouse / Spark / Snowflake Ready):** Polars writes Arrow RecordBatches through `SilverReadingsSinkPort`. Utilities can run Iceberg + DuckDB by default, plug in **ClickHouse** (`ClickHouseSilverAdapter`) for sub-50ms customer/ops time-series queries, or point Spark/Snowflake/Databricks at the exact same Iceberg catalog with zero rewrite.

---

## 2. S3 Medallion Key Layout (Bulk AMI Telemetry)

```text
s3://<utility>-integrena-data-<env>/
├── bronze/
│   └── hes=<vendor>/dt=<YYYY-MM-DD>/batch=<batch_id>/
│       ├── raw.<ext>                 # Immutable untouched file (S3 Object Lock / WORM)
│       └── metadata.json             # sha256, bytes, source_sftp_path, correlation_id, received_at_utc
├── silver/
│   ├── iceberg/                      # Apache Iceberg REST Warehouse (Polaris / Lakekeeper — Cloud & On-Prem!)
│   │   ├── meter_readings/           #   Partitioned by (days(measured_at_utc), profile_type, hes_vendor)
│   │   └── meter_assets_snapshot/    #   Compact SCD-2 Asset Parquet snapshot (zero Postgres hot-path join!)
│   └── quarantine/
│       └── dt=<YYYY-MM-DD>/hes=<vendor>/batch=<batch_id>/
│           └── quarantine.parquet    # Bad rows + exact QuarantineReasonCode + raw_line_ref
├── claim-check/
│   └── outbound/dt=<YYYY-MM-DD>/delivery=<delivery_id>/
│       └── payload.parquet           # Spillover files for >10 MB MDM/ERP deliveries (TTL 30d)
└── gold/                             # Optional Iceberg analytics (or mirrored to ClickHouse hot store)
    ├── daily_meter_totals/
    └── ami_completeness_sla/
```

---

## 3. Pure Canonical Domain Models (`energy_canonical`)

Zero framework, ORM, Pydantic, or AWS SDK imports. All domain objects are immutable `@dataclass(frozen=True)` with explicit `StrEnum` constants, prefix-based IDs (`ig_mtr_`, `ig_bat_`, `ig_job_`, `ig_slc_`, `ig_mev_`, `ig_dlv_`), and `Result[T, E]` error handling.

### Extensibility Rule (Open-Closed Vendors & OBIS Profiles)
* Built-in `HesVendor` constants cover common vendors (`landis_gyr`, `itron`, `siemens`, `zonos`, `sensus`), while all runtime registries (`VendorParserRegistry`, `HesConnectorRegistry`, `ObisMappingRegistry`) accept **custom string keys registered via Python `entry_points` or customer startup hooks** inside `utility-<customer>`. Adding a regional meter vendor (e.g., `genus`, `secure`, `kamstrup`) or utility-specific OBIS code requires **zero modifications to `integrena-core`**.
* Every `QuarantineReasonCode` carries a structured `remediation_hint` surfaced directly in `web` so Customer Support immediately knows how to resolve and replay the row.

```python
class HesVendor(StrEnum):
    LANDIS_GYR = "landis_gyr"
    ITRON = "itron"
    SIEMENS = "siemens"
    ZONOS = "zonos"
    SENSUS = "sensus"


class ProfileType(StrEnum):
    """Distinguishes 15-min/30-min interval load profiles from daily/monthly billing snapshots."""

    INTERVAL_LOAD = "INTERVAL_LOAD"
    DAILY_BILLING = "DAILY_BILLING"
    MONTHLY_BILLING = "MONTHLY_BILLING"
    INSTANTANEOUS = "INSTANTANEOUS"


class ReadingKind(StrEnum):
    """Normalized physical quantity mapped from DLMS/COSEM OBIS codes or MultiSpeak channels."""

    ACTIVE_ENERGY_IMPORT = "ACTIVE_ENERGY_IMPORT"       # OBIS 1-0:1.8.x*255 (kWh)
    ACTIVE_ENERGY_EXPORT = "ACTIVE_ENERGY_EXPORT"       # OBIS 1-0:2.8.x*255 (kWh solar/DER)
    APPARENT_ENERGY_IMPORT = "APPARENT_ENERGY_IMPORT"   # OBIS 1-0:9.8.x*255 (kVAh)
    REACTIVE_ENERGY_Q1_Q4 = "REACTIVE_ENERGY_Q1_Q4"     # OBIS 1-0:5.8.x..8.8.x*255 (kvarh)
    MAX_DEMAND_ACTIVE = "MAX_DEMAND_ACTIVE"             # OBIS 1-0:1.6.x*255 (kW)
    MAX_DEMAND_APPARENT = "MAX_DEMAND_APPARENT"         # OBIS 1-0:9.6.x*255 (kVA)
    POWER_FACTOR = "POWER_FACTOR"                       # OBIS 1-0:13.0.0*255 (unitless)
    VOLTAGE_AVG = "VOLTAGE_AVG"                         # OBIS 1-0:32.7.0*255 (V)
    POWER_ON_DURATION = "POWER_ON_DURATION"             # OBIS 0-0:94.91.13*255 (min)
    VENDOR_DIAGNOSTIC = "VENDOR_DIAGNOSTIC"             # Preserved raw OBIS (e.g. 255-255:...)


class QualityFlag(StrEnum):
    VALIDATED = "VALIDATED"
    ESTIMATED = "ESTIMATED"
    RAW_UNVALIDATED = "RAW_UNVALIDATED"
    POWER_FAIL_PARTIAL = "POWER_FAIL_PARTIAL"
    DST_AMBIGUOUS_RESOLVED = "DST_AMBIGUOUS_RESOLVED"
    REGISTER_ROLLOVER_ADJUSTED = "REGISTER_ROLLOVER_ADJUSTED"


class QuarantineReasonCode(StrEnum):
    UNKNOWN_METER_ASSET = "UNKNOWN_METER_ASSET"
    INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
    AMBIGUOUS_DST_MISSING_OFFSET = "AMBIGUOUS_DST_MISSING_OFFSET"
    NEGATIVE_CONSUMPTION_VALUE = "NEGATIVE_CONSUMPTION_VALUE"
    IMPLAUSIBLE_SPIKE_THRESHOLD = "IMPLAUSIBLE_SPIKE_THRESHOLD"
    UNSUPPORTED_UNIT_OR_OBIS = "UNSUPPORTED_UNIT_OR_OBIS"
    MALFORMED_RECORD_SCHEMA = "MALFORMED_RECORD_SCHEMA"


@dataclass(frozen=True)
class MeterAsset:
    """SCD Type-2 Authoritative Meter-to-HES Asset Directory, Grid Topology & Crosswalk."""

    id: str                                # ig_mtr_*
    meter_serial: str                      # Natural key (e.g. "LG-88412093")
    hes_vendor: HesVendor                  # Authoritative HES owning this meter
    hes_endpoint_key: str                  # Config key for multi-region HES (e.g. "zonos_west")
    hes_device_id: str                     # Vendor-specific internal ID
    service_point_id: str | None           # MDM / CIS Service Point ID
    premise_id: str | None                 # Utility Premise ID
    sap_equipment_id: str | None           # ERP / SAP IS-U Device ID
    transformer_id: str | None             # Distribution transformer ID (for storm outage grouping)
    feeder_id: str | None                  # Substation feeder ID (for storm outage grouping)
    iana_timezone: str                     # e.g. "Asia/Kolkata" or "America/Chicago"
    multiplier: Decimal                    # CT/PT scaling factor (default Decimal("1"))
    register_digits: int                   # e.g. 5 or 6 (for rollover detection)
    is_solar_bidirectional: bool
    status: MeterStatus                    # ACTIVE | INACTIVE | RETIRED | DISCONNECTED
    effective_from_utc: datetime           # SCD Type-2 validity start (accurate historical backfills!)
    effective_to_utc: datetime | None      # None = currently active assignment
    is_current: bool


@dataclass(frozen=True)
class CanonicalMeterReading:
    """IEC 62056-61 (OBIS) + IEC 61968-9 canonical reading (mirrored in Silver Iceberg / ClickHouse)."""

    meter_serial: str
    service_point_id: str | None
    profile_type: ProfileType              # INTERVAL_LOAD | DAILY_BILLING | MONTHLY_BILLING
    obis_code: str                         # e.g. "1-0:1.8.1*255" (preserved verbatim)
    reading_kind: ReadingKind              # Normalized semantic quantity
    tariff_tier: int                       # 0 = Total register, 1..8 = Time-of-Use tariff rate
    captured_at_utc: datetime              # Snapshot / billing capture timestamp (e.g. ZONOS capturedAt)
    measured_at_utc: datetime              # Actual physical measurement timestamp (e.g. max demand time!)
    interval_start_utc: datetime | None    # Populated for INTERVAL_LOAD; None for point/billing reads
    local_timestamp: str                   # Preserved ISO-8601 with explicit offset (e.g. +05:30)
    is_dst_transition: bool
    value: Decimal                         # Normalized base unit
    unit: str                              # "kWh" | "kVAh" | "kvarh" | "kW" | "kVA" | "V" | "min" | "1"
    revision: int                          # Monotonic vendor revision (higher supersedes lower)
    status_word: int                       # Raw meter bitmask statusWord (e.g. 0 = OK)
    reading_reason: int | None             # Vendor readingReason code (e.g. 1 = Scheduled Billing)
    data_source: int | None                # Vendor dataSource code
    quality_flag: QualityFlag
    source_hes: HesVendor
    source_batch_id: str
```

---

## 4. Operational PostgreSQL 16 Schema (ERD & Core Tables)

All operational tables live in one clean PostgreSQL database per Utility Cell (managed via a single clean V1 Alembic migration file during active development).

```mermaid
erDiagram
    meter_assets {
        varchar id PK "ig_mtr_*"
        varchar meter_serial "Partial UK where is_current=true"
        varchar hes_vendor "landis_gyr | itron | siemens | zonos | sensus"
        varchar hes_endpoint_key "e.g. zonos_west"
        varchar hes_device_id
        varchar service_point_id "Indexed"
        varchar premise_id
        varchar sap_equipment_id "Indexed"
        varchar transformer_id "Indexed — Storm outage grouping"
        varchar feeder_id "Indexed — Storm outage grouping"
        varchar iana_timezone "Asia/Kolkata | America/Chicago"
        numeric multiplier "DEFAULT 1"
        int register_digits "DEFAULT 5"
        boolean is_solar_bidirectional
        varchar status "ACTIVE | INACTIVE | RETIRED"
        timestamptz effective_from_utc "SCD Type-2 start"
        timestamptz effective_to_utc "nullable — SCD Type-2 end"
        boolean is_current "Indexed"
        jsonb external_ids "Cross-system crosswalk map"
        timestamptz updated_at
    }

    extraction_jobs {
        varchar id PK "ig_job_*"
        varchar correlation_id UK "MDM correlation ID"
        varchar temporal_workflow_id UK
        varchar requested_by_system "e.g. oracle_mdm"
        timestamptz range_start_utc
        timestamptz range_end_utc
        varchar delivery_mode "STREAMING | CONSOLIDATED"
        int total_slices
        int completed_slices
        int failed_slices
        varchar status "RUNNING | COMPLETED | PARTIAL_SLA | FAILED"
        timestamptz created_at
        timestamptz completed_at
    }

    extraction_slices {
        varchar id PK "ig_slc_*"
        varchar job_id FK
        varchar hes_vendor
        varchar hes_endpoint_key
        timestamptz slice_start_utc
        timestamptz slice_end_utc
        int meter_count
        varchar status "PENDING | DISPATCHED | RECEIVED | DELIVERED | FAILED"
        varchar batch_manifest_id FK "nullable"
        varchar last_error_code "nullable"
        text last_error_detail "nullable"
        timestamptz dispatched_at
        timestamptz completed_at
    }

    batch_manifests {
        varchar id PK "ig_bat_*"
        varchar hes_vendor
        varchar hes_endpoint_key
        varchar correlation_id "Indexed, nullable"
        varchar bronze_uri
        varchar bronze_sha256 UK "Idempotency / dedup"
        bigint bronze_bytes
        varchar silver_uri "nullable"
        varchar quarantine_uri "nullable"
        bigint raw_row_count
        bigint valid_row_count
        bigint quarantined_row_count
        bigint duplicate_row_count
        varchar status "RECEIVED | PROCESSING | NORMALIZED | DELIVERED | FAILED"
        timestamptz received_at
        timestamptz normalized_at
    }

    delivery_ledger {
        varchar id PK "ig_dlv_*"
        varchar idempotency_key UK
        varchar target_system "oracle_mdm | sap_isu | oms"
        varchar transport "KAFKA | S3_CLAIM_CHECK | SOAP | REST | SFTP"
        varchar source_ref_type "BATCH | METER_EVENT | METER_EVENT_CLUSTER | DEVICE_COMMAND"
        varchar source_ref_id "batch_id / event_id / cluster_ref_id"
        varchar correlation_id "Indexed"
        varchar status "IN_FLIGHT | DELIVERED | RETRYING | FAILED"
        int http_status_code "nullable"
        varchar external_ack_id "nullable"
        varchar payload_sha256
        bigint record_count
        timestamptz created_at
        timestamptz delivered_at
    }

    meter_events {
        varchar id PK "ig_mev_*"
        varchar external_event_id UK
        varchar meter_serial
        varchar event_category "OUTAGE | TAMPER | POWER_QUALITY | HARDWARE | COMMUNICATION"
        varchar event_type_code "nullable — vendor/IEC 61968-9 code"
        varchar service_point_id
        varchar transformer_id "Indexed — Feeder/Transformer grouping"
        varchar feeder_id "Indexed — Feeder/Transformer grouping"
        varchar hes_vendor
        varchar severity "SINGLE_METER | TRANSFORMER | FEEDER"
        varchar status "OPEN | ESCALATING | ESCALATED | RESOLVED"
        varchar escalation_group_workflow_id "nullable — 1 workflow per Feeder/Transformer"
        jsonb details_json "Event-category attributes"
        timestamptz detected_at_utc "Indexed for sweep"
        timestamptz escalated_at_utc "nullable"
        timestamptz resolved_at_utc "nullable"
    }

    trace_events {
        varchar id PK "ig_tev_*"
        varchar trace_id "Indexed"
        varchar parent_trace_id "Indexed, nullable"
        varchar original_trace_id "Indexed, nullable"
        varchar correlation_id "Indexed, nullable"
        varchar event_type
        varchar actor
        jsonb metadata_json "nullable"
        timestamptz created_at_utc "Indexed"
    }

    replay_ledger {
        varchar id PK "ig_rpl_*"
        varchar idempotency_key UK
        varchar target_type "BATCH | SLICE | METER | RECORD"
        varchar target_id "Indexed"
        varchar target_stage "STAGE_0..STAGE_3"
        varchar trace_id "Indexed"
        varchar parent_trace_id
        varchar original_trace_id "Indexed, nullable"
        varchar actor
        text reason
        varchar payload_sha256
        varchar status "INITIATED | IN_FLIGHT | COMPLETED | FAILED"
        timestamptz created_at_utc "Indexed"
    }

    audit_log {
        varchar id PK "ig_aud_*"
        varchar actor_subject "Indexed"
        varchar action "Indexed"
        varchar resource_type
        varchar resource_id "Indexed"
        text reason
        jsonb metadata_json
        timestamptz created_at_utc "Indexed"
    }

    extraction_jobs ||--o{ extraction_slices : "fans out"
    batch_manifests |o--o{ extraction_slices : "fulfills"
    meter_assets ||--o{ meter_events : "reports"
    batch_manifests ||..o{ delivery_ledger : "delivered via"
```

### Mandatory Database Invariants & Indexes
1. **Zero-Loss Reconciliation Constraint on `batch_manifests`:**
   ```sql
   ALTER TABLE batch_manifests ADD CONSTRAINT ck_batch_zero_loss
   CHECK (
       status NOT IN ('NORMALIZED', 'DELIVERED')
       OR raw_row_count = (valid_row_count + quarantined_row_count + duplicate_row_count)
   );
   ```
2. **Idempotent File Ingestion:** `UNIQUE (bronze_sha256)` prevents accidental double-ingestion if an HES SFTP drop uploads the exact same file twice.
3. **SCD Type-2 Uniqueness & Fast Meter-to-HES Fan-Out Index:**
   ```sql
   CREATE UNIQUE INDEX uq_meter_assets_current_serial
       ON meter_assets (meter_serial) WHERE is_current = TRUE;
   CREATE INDEX ix_meter_assets_scd2_window
       ON meter_assets (meter_serial, effective_from_utc, effective_to_utc);
   CREATE INDEX ix_meter_events_open_escalation_sweep
       ON meter_events (event_category, detected_at_utc, id)
       WHERE status IN ('OPEN', 'ESCALATING');
   ```
   * **Zero Hot-Path Postgres Queries for AMI Batches:** Whenever `meter_assets` syncs (or every 15 minutes), an async job exports `silver/iceberg/meter_assets_snapshot/` to S3/MinIO so Polars performs a local Arrow SCD-2 range join (`measured_at_utc BETWEEN effective_from_utc AND COALESCE(effective_to_utc, 'infinity')`) in <100 ms with zero PostgreSQL IOPS load.
4. **Chunked Retention Cleanup:** Any operational audit/raw event retention cleanup MUST mutate in bounded `LIMIT 1000` batches with per-batch commits and `await asyncio.sleep(0.1)` yields to prevent PostgreSQL autovacuum/WAL spikes.
