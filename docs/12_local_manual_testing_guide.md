# Local Manual & End-to-End Use-Case Testing Guide

This guide walks through starting the Integrena Single-Tenant Utility Cell locally and verifying every functional, operational, security, and resilience use case against the **10-component Modular Utility Component Simulator Suite** (`http://127.0.0.1:9100`), **Operations Cockpit UI**, **FastAPI Ops API**, **Temporal Workers**, **PostgreSQL 16**, **RustFS (S3)**, **Redpanda (Kafka)**, and optional **Analytics** (**Polaris Apache Iceberg** + **ClickHouse**) services.

All use cases are organized into **3 clear workload categories** matching production SLA boundaries:
1. **Transactional Data Sync** *(Core infra)* — OIDC/Local PDP AuthZ, Connections & Master Data Sync, Signed HMAC Webhooks & Commands, Real-Time Outages (`<5s` SLA), Notifications, Lineage, and Audited Replay.
2. **High-Volume Data Sync** *(Same Core infra)* — HES → Bronze → In-Process Polars/PyArrow Pre-VEE → Silver Parquet + Quarantine → Oracle REST Claim-Check & Itron EE SOAP MDM Delivery, Replay Gate, and Burst Scale Benchmarks.
3. **Analytics** *(Core + `analytics` profile)* — Governed Apache Iceberg Silver catalog (**Polaris**) + sub-second OLAP time-series serving (**ClickHouse**).

All commands run from the repository root:

```bash
cd <repo-root>/integrena-core
```

---

## 1. Local Infrastructure Profiles & Ports

| Command | Services Started | Workload Covered |
| :--- | :--- | :--- |
| `pnpm infra:up` | **Core** (`postgres`, `temporal`, `redpanda`, `rustfs`, `sftpgo`, `keycloak`) | **Category 1 (Transactional)** + **Category 2 (High-Volume HES → MDM)** |
| `pnpm infra:up:analytics` | Core + **Polaris (Iceberg)** + **ClickHouse** | **Category 3 (Analytics)** |
| `pnpm infra:up:obs` | Core + **OpenObserve** + **OTel Collector** | Optional OTLP traces, metrics & log-scrubbing audits |
| `pnpm infra:up:full` | All 11 services (Core + Analytics + Observability + Temporal UI) | Full pre-release soak test |
| `pnpm bootstrap` | Clean volume wipe (`down -v`) + `pnpm infra:up` (Day-0 platform config: migrations, empty bucket, certs, default alert routes — **0 connections, 0 business rows**) | Start completely from scratch |
| `pnpm db:seed` | Optional demo data seeder (10 connections, 200+ sample records, sample batches/meter events) | Quick UI demo without manual connection setup |
| `pnpm infra:restart` | Restart Core containers (preserves volumes; `:analytics`, `:obs`, `:full` also available) | Clean container restart without losing data |

### Key Local Service Endpoints

| Service | Local URL / Port | Purpose |
| :--- | :--- | :--- |
| **Operations Cockpit Web UI** | `http://localhost:5173` | React 19 UI (OIDC sign-in + all operational screens) |
| **Operations Cockpit API** | `http://127.0.0.1:8000` | Pure HTTP FastAPI API + OpenAPI (`/docs`) |
| **10 Utility Simulators & Control Plane** | `http://127.0.0.1:9100` | `/health`, `/sim/*`, `/hes/*`, `/cis/sap-isu`, `/gis/esri`, `/eam/maximo`, `/mdm/*`, `/oms/core` |
| **PostgreSQL 16** | `localhost:5432` | Operational DB (`integrena` / `integrena_local`) |
| **Temporal Server (gRPC)** | `localhost:7233` | Durable workflow orchestration server (`pnpm debug:temporal` adds UI on `:8233`) |
| **RustFS (S3)** | `http://localhost:9000` (Console `:9001`) | Bronze raw payloads, Silver Parquet, Quarantine Parquet (`rustfsadmin` / `rustfsadmin`) |
| **Redpanda (Kafka)** | `localhost:19092` (Schema Registry `:18081`) | Local Kafka-protocol broker for real-time outage & AMI streaming |
| **SFTPGo (Local SFTP)** | `localhost:2022` (Admin UI `:8085`) | Local SFTP drop server for HES file ingestion |
| **Local Dev Keycloak (OIDC)** | `http://localhost:8088` | Local-only OIDC IdP (`admin` / `admin_local`, never deployed in customer cells) |
| **Polaris Iceberg (`:analytics`)** | `http://localhost:8181` (Management `:8182`) | Apache Iceberg REST catalog (`default-realm`, `root` / `s3cr3t`) |
| **ClickHouse (`:analytics`)** | `http://localhost:8123` (Native `:9009`) | Hot OLAP time-series serving (`integrena`) |
| **OpenObserve (`:obs`)** | `http://localhost:5080` (OTLP `:4317` / `:4318`) | Optional OTLP technical observability (`root@integrena.local` / `integrena_local`) |

---

## 2. Step 0 — Setup, Bootstrap & Preflight

```bash
pnpm install
pnpm setup
pnpm bootstrap        # Clean Docker volumes + Core infra + migrations + Day-0 config (0 connections, 0 business rows)
pnpm dev              # Starts API (:8000), Temporal Worker, 10 Simulators (:9100), and Cockpit UI (:5173)
# Optional: run `pnpm db:seed` only if you want pre-populated demo connections & sample records
```

*(If your stack is already running and healthy, use `pnpm infra:up` instead of `pnpm bootstrap` — it is strictly idempotent and exits immediately with zero restarts.)*

Verify readiness:

```bash
pnpm status
uv run python -m simulators.control.cli status
```

**Pass Criteria:**
- `pnpm status` reports all Core infra containers and app ports `UP`.
- `GET http://127.0.0.1:8000/readyz` returns `200 OK`.
- `GET http://127.0.0.1:9100/health` lists all 10 isolated simulator components (`hes_landis_gyr`, `hes_itron`, `hes_siemens`, `hes_zonos`, `cis_sap_isu`, `gis_esri`, `eam_maximo`, `mdm_oracle`, `mdm_itron_ee`, `oms_core`).

### Local Keycloak Dev Accounts

Open **`http://localhost:5173`** (redirects to `http://localhost:8088/realms/integrena`). Password for all three accounts: **`integrena123`**.

| Role | Email / Username | Org Units | Expected Capabilities |
| :--- | :--- | :--- | :--- |
| **Full Admin** *(start here)* | `admin@utility.local` | `opco_root`, `div_north`, `div_south` | All read screens, Connections CRUD, Discover & Sync, Workflows Cancel/Terminate & Schedule controls, 4-Stage Replay execution, Alert Rules, Audit Log |
| **Operator** | `operator@utility.local` | `div_north` | Preview replays, reprocess quarantine, Connections create/test/sync, Workflows Cancel & Schedule Trigger/Pause/Resume, Retry failed notifications; **denied (403)** on admin replay, Terminate, connection delete, or `/audit-log` |
| **Viewer** | `viewer@utility.local` | `div_south` | Read-only across all screens; all mutating actions disabled/hidden and **denied (403)** by API |

---

## 3. Category 1 — Transactional Data Sync (Core Infra)

### 1A. AuthN & 4-Layer Local PDP AuthZ
| Test ID | Action | Pass Criteria |
| :--- | :--- | :--- |
| **TX-1.1** | Call `GET http://127.0.0.1:8000/api/v1/connections` with no `Authorization` header. | Returns `401 Unauthorized`. |
| **TX-1.2** | Sign in as `viewer@utility.local` (`integrena123`). Attempt to trigger a connection sync, open `/audit-log`, or edit a notification route. | Read screens render; `/audit-log` shows Access Restricted; write actions disabled in UI and return `403 Forbidden` at API. |
| **TX-1.3** | Sign in as `operator@utility.local`. Trigger a sync (allowed) and attempt `POST /api/v1/replay/execute` (denied). | Sync succeeds; admin replay returns `403`. |
| **TX-1.4** | Sign in as `admin@utility.local`. Verify `/`, `/connections`, `/workflows`, `/explorer`, `/notifications`, and `/audit-log` load cleanly. | Full access granted. |

### 1B. Connections Hub, Component Fault Isolation & Master Data Sync
| Test ID | Action | Pass Criteria |
| :--- | :--- | :--- |
| **TX-2.1** | Open **Connections** (`/connections`) and run **Test Connection** on all 10 seeded connections (`ig_con_local_*`). | All 10 return `HEALTHY` (`200 OK` on `{mount}/health`). |
| **TX-2.2** | Run **Discover Entities** on **SAP IS-U CIS** (`/cis/sap-isu`), **IBM Maximo EAM** (`/eam/maximo`), and **Esri GIS** (`/gis/esri`). | CIS discovers `Consumers`, `Premises`, `ServicePoints`, `ServiceOrders`; EAM discovers `MeterAssets`, `WorkOrders`; GIS discovers `GridTopology`. |
| **TX-2.3** | Trigger **Manual Sync** across discovered entities on CIS, EAM, and GIS. | `energy.ConnectionEntitySyncWorkflow` completes in **Workflows** (`/workflows`); **Data Explorer** (`/explorer`) displays all 200 seeded simulator records + baseline records; `checkpoint_cursor` advances. |
| **TX-2.4** | Immediately trigger a second **Manual Sync** on `MeterAssets` and run **Data Quality / Orphans** (`GET /api/v1/data/quality/orphans`). | Zero duplicate rows, `records_failed == 0`, zero unintended orphan meters. |
| **TX-2.5** | **Component Fault Isolation:**<br>`uv run python -m simulators.control.cli set cis_sap_isu --health FAULTED`<br>Run **Test Connection** on **SAP IS-U CIS** and **Esri GIS**. | CIS returns `503` while **Esri GIS** stays `200 HEALTHY`. Restore:<br>`uv run python -m simulators.control.cli set cis_sap_isu --health HEALTHY` |
| **TX-2.6** | **OAuth Token Rotation (`DEGRADED`):** Set `cis_sap_isu` to `DEGRADED`, trigger a multi-page `ServiceOrders` sync. | Simulator injects deterministic `401 TOKEN_EXPIRED`; connector refreshes `/cis/sap-isu/oauth/token` and finishes pagination with zero lost records. |

### 1C. Signed Webhooks & Service / Work Order Orchestration
| Test ID | Action | Pass Criteria |
| :--- | :--- | :--- |
| **TX-3.1** | Configure `cis_sap_isu` with the seeded HMAC secret (`/tmp/integrena-secrets/sap_isu_webhook_hmac`) and tick:<br>`export SIM_CIS_SECRET="$(cat /tmp/integrena-secrets/sap_isu_webhook_hmac)"`<br>`uv run python -m simulators.control.cli set cis_sap_isu --webhook-url http://127.0.0.1:8000/api/v1/ingress/sap-isu --webhook-secret-env SIM_CIS_SECRET`<br>`uv run python -m simulators.control.cli tick cis_sap_isu` | API returns `202 Accepted`; raw webhook lands in `raw_event_audit` / RustFS; `ConnectionEntitySyncWorkflow` persists `CIS-SO-SIM-*` in **Data Explorer**. |
| **TX-3.2** | **Tampered HMAC Rejection:** Set `export SIM_BAD_SECRET="wrong-secret"`, reconfigure `cis_sap_isu`, and `tick`. | API rejects with `401`; `emit_errors` increments; zero unverified orders persisted. |
| **TX-3.3** | In **Workflows** (`/workflows`) → **Schedules**, test **Trigger Now**, **Pause** (with note), and **Resume** on an active schedule. | Mutations succeed and appear in **Audit Log** (`/audit-log`). |

### 1D. Real-Time Outage Burst, Escalation & OMS Delivery (`<5s` SLA)
| Test ID | Action | Pass Criteria |
| :--- | :--- | :--- |
| **TX-4.1** | Set `hes_landis_gyr` to `CRITICAL` load and emit an outage burst:<br>`uv run python -m simulators.control.cli set hes_landis_gyr --load CRITICAL --health HEALTHY`<br>`uv run python -m simulators.control.cli tick hes_landis_gyr` | Events flow `Redpanda (energy.outages.realtime) → Stream Bridge → Temporal OutageBatchWorkflow → Postgres + OMS Core`; outage meter events appear in **Integration → Data → Meter Events** (`/explorer?entityKey=meter_events`). |
| **TX-4.2** | Run zero-loss reconciliation:<br>`uv run python -m simulators.control.cli reconcile` | `outages_emitted == oms_outages_received`, `zero_duplicates_verified: true`, `healthy_reconciliation: true`, `max_detection_latency_ms < 5000`. |
| **TX-4.3** | **Degraded OMS Recovery:**<br>`uv run python -m simulators.control.cli set oms_core --health DEGRADED`<br>`uv run python -m simulators.control.cli tick hes_landis_gyr` | Initial `503` retries cleanly; final OMS count matches emitted count with **`duplicate_attempts == 0`**. Reset via:<br>`uv run python -m simulators.control.cli reset` |

### 1E. Notifications, End-to-End Lineage & Audited Replay
| Test ID | Action | Pass Criteria |
| :--- | :--- | :--- |
| **TX-5.1** | Open **Notifications** (`/notifications`): verify unread bell count, **Mark Read**, **Acknowledge**, **Retry** failed delivery, **Send Test Alert** (`POST /api/v1/notifications/test`), and **My Preferences**. | Unread badge updates; `IN_APP` / `LOCAL_SINK` mark `DELIVERED`; safety-critical outage alerts remain non-suppressible. |
| **TX-5.2** | Open **Lineage** (`/lineage`) and search by `correlation_id` (e.g., `corr-mdm-local-001` or a fresh batch). | Full causal timeline renders (`BRONZE_LANDED → PREVEE_COMPLETED → DELIVERY_CONFIRMED`). |
| **TX-5.3** | Inspect a record in **Data Explorer** (`/explorer/<entityKey>/<recordId>`), click **Preview Blast Radius** (`POST /api/v1/replay/preview`), enter an incident reason, and click **Execute Replay** (`POST /api/v1/replay/execute`) as `admin@utility.local`. | `energy.ReplayWorkflow` executes idempotently with zero duplicate OMS/MDM side effects and logs actor + reason in **Audit Log** (`/audit-log`). |

---

## 4. Category 2 — High-Volume Data Sync: HES → MDM (Core Infra)

> **Note:** High-volume HES → MDM sync uses **in-process Polars + PyArrow** and **Object Storage (RustFS) Silver Parquet + Claim-Check**. Neither Polaris nor ClickHouse is required in the critical HES → MDM sync path.

### 2A. Multi-Vendor Bronze Ingestion, Pre-VEE, Quarantine & MDM Delivery
| Test ID | Action | Pass Criteria |
| :--- | :--- | :--- |
| **HV-1.1** | Trigger an **MDM → Multi-HES Extraction** from **Extractions** (`/extractions`) or tick all 4 HES vendors:<br>`uv run python -m simulators.control.cli tick hes_landis_gyr`<br>`uv run python -m simulators.control.cli tick hes_itron`<br>`uv run python -m simulators.control.cli tick hes_siemens`<br>`uv run python -m simulators.control.cli tick hes_zonos` | All 4 formats (CMEP CSV, MultiSpeak XML, EnergyIP NDJSON, ZONOS DLMS JSON) land in RustFS Bronze; `MdmHesExtractWorkflow` + `HesVendorExtractChildWorkflow` complete. |
| **HV-1.2** | Open **Batches** (`/batches`), inspect **Raw Snippet** drawer, and verify row accounting. | Status progresses `BRONZE_LANDED → PREVEE_COMPLETED → DELIVERED`; strict invariant holds: `raw_rows == valid_rows + quarantined_rows + duplicate_rows` (**ZERO-LOSS OK**). |
| **HV-1.3** | **Quarantine-and-Continue:**<br>`uv run python -m simulators.control.cli set hes_landis_gyr --health DEGRADED`<br>`uv run python -m simulators.control.cli tick hes_landis_gyr` | Valid readings still reach Silver Parquet & MDM; corrupt rows route to **Quarantine** (`/quarantine`) with explicit `QuarantineReasonCode`. |
| **HV-1.4** | In **Quarantine** (`/quarantine`), trigger **Reprocess Quarantine** with an operator reason. | Reprocess completes; **Audit Log** records actor, batch ID, and reason. |
| **HV-1.5** | Inspect **Deliveries** (`/deliveries`) and check simulator stats (`GET /mdm/oracle/sim/stats`, `GET /mdm/itron-ee/sim/stats`). | Oracle MDM validates inline SHA-256 and S3 Claim-Check payloads; Itron EE MDM returns SOAP `ITRON-EE-ACK-*`; `duplicate_delivery_attempts == 0`. |
| **HV-1.6** | **MDM Chaos Recovery:** Set `mdm_oracle` and `mdm_itron_ee` to `DEGRADED`, deliver Silver batches, and inspect retries. | Transient `429`/`503` recover automatically via Two-Phase Delivery Ledger; non-retryable Itron EE `VENDOR_ERROR` (`ITRON_EE_SOAP_ERROR`) halts cleanly without infinite retry loops. |

### 2B. Automated Determinism, Edge-Case Matrix & High-Volume Burst Certification

```bash
# 1. Temporal Replay Non-Determinism Gate (all 11 golden workflow histories)
uv run python -m simulators.replay_gate.cli \
  --history-dir simulators/fixtures/temporal_histories \
  --require-all-workflows

# 2. Fast CI Scale & 3-Way Crash-Recovery Certification (5K outages + 9,625 AMI rows)
uv run python -m simulators.outage_burst_bench.cli --preset ci

# 3. Full High-Volume Burst Benchmark (500K outage events + simultaneous AMI backfill)
uv run python -m simulators.outage_burst_bench.cli \
  --preset full-burst \
  --output-json /tmp/outage_burst_report.json

# 4. Full Monorepo Quality Gate (Python + TypeScript)
pnpm check
```

**Pass Criteria:**
- Replay gate: `all_passed: true`, `11/11` histories passed, `0` missing workflow types.
- Burst benchmark: `<5s` P99 outage detection-to-OMS latency, `raw == valid + quarantined + duplicate`, `0` lost or duplicate events across SIGKILL crash recovery, bounded RSS memory.
- `pnpm check`: 100% green (`ruff`, `mypy --strict`, `tach`, `pytest`, `oxlint`, `tsc`, `vitest`).

---

## 5. Category 3 — Analytics (Core + Polaris Iceberg & ClickHouse)

Start the Analytics profile (preserves existing Core volumes; omits OpenObserve/OTel):

```bash
pnpm infra:up:analytics
```

To enable ClickHouse hot OLAP serving in local `.env`:

```bash
INTEGRENA_CLICKHOUSE_ENABLED=true
```

| Test ID | Action | Pass Criteria |
| :--- | :--- | :--- |
| **AN-1.1** | Run `pnpm status` and verify **Polaris (Iceberg)** (`localhost:8181`) and **ClickHouse** (`http://localhost:8123/ping`) report `UP`. | Polaris reachable on `:8181`; ClickHouse returns `Ok.`. |
| **AN-1.2** | Run an AMI batch through `IcebergRestSilverSink` / `CompositeSilverSink` (Parquet + Iceberg + ClickHouse). | Silver table commits atomically to Polaris Iceberg namespace with snapshot metadata; ArrowStream rows land in ClickHouse `ami_silver_readings`. |
| **AN-1.3** | Query historical meter intervals via ClickHouse / `SilverReadingsQueryPort` (time-range & OBIS filters). | Sub-second query response matching exact Silver Parquet row counts and sums. |
| **AN-1.4** | **Sink Failure Isolation:** Stop ClickHouse mid-batch while `CompositeSilverSink` uses `ParquetSilverSink` as primary. | Core Silver Parquet & HES → MDM sync remain protected without corrupting operational Postgres state. |

---

## 6. Troubleshooting & Clean Shutdown

| Need | Command |
| :--- | :--- |
| Check live `UP`/`DOWN` status of all infra & dev app ports | `pnpm status` |
| Start only API, Worker, and Simulators | `pnpm dev:backend` |
| Start only Cockpit Web UI | `pnpm ui` |
| Start optional OTLP tracing (OpenObserve + OTel Collector) | `pnpm infra:up:obs` |
| Restart Docker containers cleanly (keeps DB & RustFS data) | `pnpm infra:restart` |
| Tail Docker container logs | `pnpm infra:logs` |
| Wipe volumes and re-run fresh migrations + Day-0 platform config (0 business rows; run `pnpm db:seed` for optional demo data) | `pnpm bootstrap` |
| Stop all local Docker containers | `pnpm infra:down` |
