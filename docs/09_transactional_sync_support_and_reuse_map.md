# 09 — Transactional App-to-App Sync, <2s Support Lineage, 4-Stage Replay & `soopa_mono` Reuse Map

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Scope:** Transactional Utility Syncs (Lane 3), Instant Customer Support Experience (<2s), Full Pipeline + Payload Visibility, Surgical 4-Stage Replay, and Concrete Code Reuse from `soopa_mono`

---

## 1. Transactional App-to-App Sync in Utilities (Lane 3: `commands-erp`)

Alongside high-volume AMI telemetry (Lane 1) and Storm Outages (Lane 2), every utility runs mission-critical **transactional app-to-app synchronizations**:

* **CIS / CRM (SAP IS-U, Oracle CC&B, Salesforce) ↔ MDM ↔ HES:** Customer Move-In / Move-Out, Meter Install / Swap / Retire (`meter_assets` SCD Type-2), Service Point lifecycle, Remote Connect / Disconnect commands.
* **Field Service (IBM Maximo, SAP PM) ↔ CIS / ERP:** Truck-roll Work Orders, Field Meter Verification, Contractor Vendor Invoices & Purchase Orders.

### End-to-End Transactional Sync Flow

```mermaid
sequenceDiagram
    participant Src as Source App<br/>(CIS / Maximo / MDM)
    participant Ing as FastAPI Webhook /<br/>Temporal Poll Schedule
    participant Bronze as Bronze Audit Store<br/>(raw_event_audit + S3)
    participant PG as Silver Postgres<br/>(Canonical Entity + Crosswalk)
    participant WF as Plain Python Temporal Workflow<br/>(commands-erp)
    participant Ledger as delivery_ledger +<br/>S3 Outbound Payload Ref
    participant Dest as Target App<br/>(SAP IS-U / Oracle MDM / HES)

    Src->>Ing: Event arrives (e.g. work_order.created / meter.swapped)
    Ing->>Bronze: Persist untouched raw JSON/XML + sha256 + correlation_id
    Ing->>WF: Start workflow(event_id, bronze_ref)
    WF->>PG: Normalize & upsert Silver Canonical Entity + Crosswalk IDs
    opt Out-of-order parent dependency (e.g. Service Point not yet in SAP)
        WF->>WF: await workflow.wait_condition(parent_linked) [Temporal Signal]
    end
    WF->>Ledger: Phase 1: Claim idempotency_key + store compressed outbound wire payload on S3
    WF->>Dest: Deliver via connectors (mTLS / OAuth2 / 429 Retry-After)
    Dest-->>WF: 200 OK (external_ack_id)
    WF->>Ledger: Phase 2: Mark DELIVERED + persist external_ack_id
    WF->>PG: Link source_id <-> external_ack_id in Crosswalk (wakes any waiting child flows!)
```

### Key Properties of Transactional Sync
1. **Zero Custom `WaitForGem` State Machine:** Out-of-order parent-child dependencies (e.g., Work Order arriving before Service Point finishes syncing to SAP) use native Temporal `workflow.wait_condition(...)` signalled the instant the parent crosswalk ID lands.
2. **Zero Duplicate Side Effects:** Every outbound write passes through `delivery_ledger` (Two-Phase Idempotency) + respects HTTP `429 Retry-After` natively in Temporal.
3. **Plain Python Customer Logic:** Each utility writes clean, testable sync functions (`sync_work_order_to_sap(order, sap)`) inside `utility-<customer>/src/*/flows/` — zero UI Stitch configuration overhead.

---

## 2. Sub-2-Second Customer Support Experience & Full Pipeline Visibility

Integrena is engineered around **3 Support & Customer Guarantees**:
1. **Answer any support ticket in <2 seconds**
2. **View the full visual pipeline AND the exact data at every stage**
3. **Replay data surgically from any stage (batch OR single meter / single record)**

### 2.1 One Global Search Bar → Instant Plain-English Diagnosis (<2s)
A single search input in `web` resolves **any identifier**: `meter_serial`, `service_point_id`, `correlation_id`, `batch_id`, `work_order_id`, `external_ack_id`, or `meter_event_id`.

* **Latency Architecture:**
  * Transactional & operational lookups (`meter_assets`, `extraction_jobs`, `extraction_slices`, `batch_manifests`, `delivery_ledger`, `meter_events`, `raw_event_audit`) hit indexed **PostgreSQL 16** in **<15 ms**.
  * Bulk AMI meter/OBIS lookups across 1B+ rows hit **ClickHouse** (`ORDER BY (meter_serial, measured_at_utc, obis_code)`) in **<50 ms** (or DuckDB over compacted Iceberg when ClickHouse is not deployed).
* **Diagnosis Banner:** Immediately summarizes root cause + next action:
  * *"❌ Quarantined in Batch `ig_bat_92` (02:14 UTC): `AMBIGUOUS_DST_MISSING_OFFSET` — [View Raw Snippet] [Fix & Replay]"*
  * *"⏳ Waiting on Itron HES Slice 6/7 (dispatched 42m ago) — [View Slice]"*
  * *"⏸ Waiting on parent Service Point `SP-4410` sync to SAP IS-U — [View Parent]"*
  * *"✅ Delivered to SAP IS-U (`ACK-4410`) at 02:18 UTC — [Inspect Wire Payload]"*

### 2.2 Visual Pipeline Graph (Pure Python Flows, Full Visual UX)
Even though workflows are authored in **pure Python in Git**, every deployed workflow exports a lightweight **Static Stage Graph Manifest** (`PipelineGraphSpec`: ordered nodes + edges such as `HES SFTP → Bronze Raw → Polars Pre-VEE → Silver Canonical → MDM Kafka / SAP IS-U`).

`web` reuses the existing pipeline visualization component from `soopa_mono` and overlays **live per-stage telemetry**:
* Live row/record counts, pass/quarantine/error badges, P99 latency, and Kafka lag per stage.
* Clicking any node opens that stage's exact records, logs, and replay controls.

### 2.3 Inspecting Exact Data at Every Stage (Without 3× Storage Cost)

| Stage | Bulk AMI Telemetry (1B rows/day) | Transactional Sync (CIS / ERP / Work Orders) |
| :--- | :--- | :--- |
| **Stage 1: Bronze (Raw Source)** | **S3 Byte-Range Viewer (~30 ms):** Polars records `(raw_byte_offset, raw_byte_length)` on Silver & Quarantine rows. Clicking *"View Raw"* runs an HTTP S3 Range GET to display the exact 400-byte XML/JSON/CMEP snippet from a 1 GB Bronze file without downloading the whole file. | **Direct Audit View:** Reads exact raw inbound JSON/XML from `raw_event_audit` / Bronze S3 archive. |
| **Stage 2: Silver (Canonical / Quarantine)** | **ClickHouse / Iceberg Query (<50 ms):** Full canonical table view (`obis_code`, `tariff_tier`, `capturedAt`, `measuredAt`, `value`, `revision`, `statusWord`, `quarantine_reason`). | **PostgreSQL Canonical View:** Shows normalized entity + all linked cross-system IDs (`cis_id ↔ sap_id ↔ mdm_id`). |
| **Stage 3: Outbound Target Wire Payload** | **Deterministic On-the-Fly Projection (<50 ms):** Re-projects any selected meter's Silver rows into the exact MDM Kafka / SAP wire format on demand (zero cost to store 1B redundant target copies). | **Persisted Compressed S3 Payload:** `delivery_ledger.outbound_payload_s3_uri` stores the exact compressed request + response body sent to SAP/MDM/HES. |

---

## 3. Surgical 4-Stage Replay Engine (With Dry-Run Preview Diff)

Every replay operation is **RBAC-gated** (`ops:replay_admin` / `ops:operator`), **idempotent**, **reason-audited** in `audit_log`, and supports both **Batch/Slice Scope** AND **Single-Meter / Single-Record Surgical Scope**:

| Replay Stage | Scope Options | Trigger Scenario | Execution Mechanics |
| :--- | :--- | :--- | :--- |
| **Stage 0: Source (Re-Fetch from HES/Source)** | Single failed HES slice OR specific `meter_serial[]` | HES timed out, dropped corrupt file, or missed meters | Re-dispatches `dispatch_hes_extract_slice` for **only** that slice/meter subset. |
| **Stage 1: Bronze (Raw S3 WORM / Audit)** | Full batch OR filtered single `meter_serial` / `event_id` | Fixed parser bug, updated CT/PT multiplier, or corrected SCD-2 meter swap | Re-streams immutable Bronze raw data through Polars/Normalizer → commits higher `revision` to Silver → delivers downstream. |
| **Stage 2: Quarantine** | Full `quarantine.parquet` OR selected rows (with optional audited override) | Missing `MeterAsset` synced or DST rule fixed | Reprocesses only quarantined rows → newly valid rows enter Silver & deliver to MDM/SAP. |
| **Stage 3: Silver (Canonical → Egress Only)** | Full batch OR single `meter_serial` + date range OR single transactional record | SAP IS-U / Oracle MDM outage or mapping fix (Silver is already clean) | Skips Source & Parsing completely → reads Silver → projects wire payload → delivers with new replay `idempotency_key`. |

### Dry-Run Preview Diff (Before Committing Production Replay)
Before clicking **Confirm & Replay**, Support can click **Preview Replay**:
* Runs the normalization/projection in read-only dry-run mode (zero DB writes, zero outbound HTTP/Kafka sends).
* Displays a side-by-side diff (**Previous Silver / Outbound Payload** vs. **New Replayed Silver / Outbound Payload**) so operators verify exact billing/OBIS values before re-delivering to SAP IS-U or Oracle MDM.

---

## 4. Concrete Code Reuse Map (`soopa_mono` → `integrena`)

Integrena **does NOT rebuild solved engineering from scratch**. Roughly **75–80%** of core application and platform code is cleanly ported from `/Users/apple/soopa_mono` into `/Users/apple/engineering/integrena` (**clean fork/port** — never a runtime dependency on `soopa_mono` so Integrena remains 100% self-contained, cloud-agnostic, and cleanly auditable by enterprise utilities).

### 4.1 Package-by-Package Reuse Verdict for `soopa_mono/core/platform/packages/` (21 Packages Audited)

| `soopa_mono/core/platform/packages/` | Verdict | Target in `integrena-core` | Notes / Adaptation |
| :--- | :--- | :--- | :--- |
| **`seedwork`** | **✅ REUSE 100%** | `platform/seedwork` (`seedwork`) | Pure `Result[T, E]`, prefix IDs, `AggregateRoot`, `JsonDict`/`JsonValue`, `DomainEvent`, UTC/SHA-256 validators. |
| **`observability`** | **✅ REUSE 100%** | `platform/observability` (`observability`) | `structlog` structured logging + OpenTelemetry OTLP instrumentation + secret scrubber. |
| **`strace`** | **✅ REUSE 100%** | `platform/strace` (`strace`) + `apps/api` | Unified trace waterfall & lineage model powering the existing Ops UI. |
| **`replay`** | **✅ REUSE 100%** | `platform/replay` (`replay`) | Replay command/audit mechanics extended to 4-Stage Surgical Replay + Preview Diff. |
| **`shttp`** | **✅ REUSE ~95%** | `platform/http_client` (`http_client`) | Hardened IP-pinned SSRF pooled `httpx` client, 429 `Retry-After`, mTLS, OAuth2, circuit breaker, and XXE-safe SOAP client. |
| **`sftp`** | **✅ REUSE ~90%** | `platform/sftp` (`sftp`) | Outbound SFTP delivery client with atomic temp-upload + rename (`SFTPGo` handles cloud-agnostic inbound SFTP). |
| **`security`** | **✅ REUSE ~90%** | `platform/security` (`security`) | Crypto helpers, SSRF/egress validation, XML scrubbing, signature verification. |
| **`storage`** | **✅ REUSE ~90%** | `platform/storage` (`storage`) | Pure `ObjectStoragePort`, PyArrow streaming codecs, `ClaimCheckRouter`, and `storage.adapters` (`obstore` + POSIX) with Byte-Range GET. |
| **`webhooks`** | **✅ REUSE ~85%** | `platform/webhooks` (`webhooks`) + `apps/api` | Inbound webhook endpoint registry, event routing, discriminator resolution, verification & idempotent Bronze capture. |
| **`cache`** | **✅ REUSE ~80%** | `platform/cache` (planned) | L1 in-memory TTL cache (OIDC JWKS, secrets, topology snapshots). |
| **`secret-store`** | **✅ REUSE ~80%** | `platform/secret_store` (`secret-store`) | Keep abstract `SecretProviderPort` + K8s External Secrets Operator `..data` symlink-safe tmpfs loader (zero AWS lock-in). |
| **`schemas`** | **✅ REUSE ~75%** | `solutions/energy/canonical` / `solutions/energy/ami` | Shared Arrow/JSON Schema & payload validation helpers. |
| **`database`** | **✅ REUSE ~70%** | `platform/database` (`database`) + `platform/{audit,connections,delivery_ledger,entity_map,webhooks}` + `solutions/energy/store` + `migrations/` | Keep domain-agnostic SQLAlchemy async engine, `Base`, UoW, session runners & COPY ingestor in `platform/database`; host industry-agnostic capability repositories in `platform/*`, Energy ORM mappers/repos in `solutions/energy/store`, and Utility Cell Alembic schema in `migrations/`; **drop multi-tenant shard router**. |
| **`notification`** | **✅ OPTIONAL (~70%)** | `platform/notification` (optional) | Reuse if utilities want built-in email/Slack/Teams/PagerDuty alerting for Quarantine spikes, Cert expiry, or SLA breaches. |
| **`sharding`** | **❌ DROP (0%)** | — | Multi-tenant DB sharding — eliminated by Single-Tenant Utility Cells (1 Postgres DB per utility). |
| **`config-sync`** | **❌ DROP (0%)** | — | Control-Plane → Data-Plane SSE replication — eliminated by Single-Tenant Utility Cells. |
| **`orchestration`** | **🔄 SWAP TO TEMPORAL** | `platform/temporal` (Temporal Python SDK) | Replaced by Temporal (native multi-hour workflows, signals, live `@workflow.query`, `Replayer`, Web UI). |
| **`scheduler`** | **🔄 SWAP TO TEMPORAL** | Temporal Schedules | Replaced by native Temporal Schedules (Iceberg compaction, Cert expiry, Feeder outage sweep). |
| **`pubsub` (`db://`)** | **🔄 SWAP TO KAFKA** | `platform/pubsub` (`confluent-kafka` / `librdkafka` + Redpanda / Strimzi) | Postgres pub/sub cannot absorb 500K storm Last-Gasp events/2 min; Kafka handles it natively. |
| **`outbox`** | **🔄 SIMPLIFY** | Temporal + `delivery_ledger` | Mostly superseded by Temporal durability + Two-Phase `delivery_ledger` (only retain tiny outbox if transactional CDC→Kafka atomicity is needed). |
| **`identity`** (4-Layer Local PDP + `ltree`) | **✅ REUSE AUTHZ (~70%)** | `platform/authz` + `apps/api/auth` | **Keep** the 4-Layer Local PDP (`ltree` utility Region/Circle/Division hierarchy + fail-closed `503` capability checks); **drop** multi-tenant SaaS signup & Casdoor-specific admin coupling — authenticate purely via standard OIDC (`Entra ID` / `Okta` / `Keycloak`). |

**Scorecard:** **15 of 21 `soopa core` packages** carry directly over into `integrena-core`!

### 4.2 Domain, AMI & UI Reuse (`soopa_mono/apps/ip/` → `integrena`)

| Integrena Target Module | Source in `/Users/apple/soopa_mono` | Reuse % | Required Adaptation for Integrena |
| :--- | :--- | :--- | :--- |
| **`core/services/web` + `core/ui`** | `apps/ip/packages/ui` (`VisualStitchPipeline`, `EntityRecordDetailPage`, `IpTraceDetailPage`, `ReplayDialog`, `ConnectionOverviewTab`, `<ConnectorIcon>`) + `@soopa/ui` | **~80%** | Remove `CreateStitchPage`, Blueprint picker, Field Mapper authoring; wire Global Search, Slice Tracker, Quarantine Workbench, and Preview Diff Replay. |
| **`solutions/energy/ami`** | `apps/ip/packages/ip/src/ip/engine/` Gear 2 columnar ingestion (`BufferRawIntervalBatchUseCase`, `ProcessIntervalBatchUseCase`, `BatchManifest`, Polars/Arrow pipeline) | **~75%** | Keep 100% source-/sink-agnostic: add `BatchIngestContext`, SCD-2 snapshot join, DST 23h/25h + exact `Decimal(38, 12)` Pre-VEE engine, consuming `storage.ports`/`storage.codecs` and declaring hexagonal `AmiVendorParserPort` / `SilverReadingsSinkPort`. |
| **`solutions/energy/canonical`** | `apps/ip/packages/ip/src/ip/solutions/domains/energy/canonical.py` | **~80%** | Upgrade to IEC 62056-61 OBIS + IEC 61968-9 (`obis_code`, `tariff_tier`, `capturedAt`/`measuredAt`, `revision`, `statusWord`) + SCD-2 `MeterAsset` + `HesVendor.ZONOS`. |
| **`solutions/energy/connectors`** | `apps/ip/packages/ip/src/ip/solutions/domains/energy/{landis,itron,siemens}` + Two-Phase Outbound Ledger (`platform/delivery_ledger`) + 429 handling (`platform/http_client`) | **~85%** | Strip multi-tenant `tenant_id` lookups; add concrete streaming parsers (`zonos`, `landis_gyr`, `itron`, `siemens`, `canonical_generic`), Parquet/PyIceberg/ClickHouse/DuckDB sinks & queries, discovery adapters, and utility enterprise adapters consuming `platform/{http_client,storage,delivery_ledger,connections}`. |
| **Explicitly Left Behind (NOT Copied)** | `Stitches`, `BlueprintManifest`, `stitch_connection_bindings`, `config_sync`, TMS/Shopify demos | **0%** | Replaced cleanly by `2 + N` repos and plain Python Temporal flows in `utility-<customer>`. |
