# Local Manual Testing Guide

This guide walks through starting the Integrena Single-Tenant Utility Cell locally and manually verifying every end-to-end flow across the **Operations Cockpit UI**, **FastAPI Ops API**, **Temporal Workers**, **PostgreSQL 16**, **RustFS (S3)**, and **Local Utility Simulators**.

All commands run from the repository root:

```bash
cd <repo-root>/integrena-core
```

---

## 1. Prerequisites & One-Time Setup

Install workspace dependencies and ensure `.env` exists (automatically copied from `.env.example` if missing):

```bash
pnpm install
pnpm setup
```

Key local service ports:

| Service | Local URL / Port | Purpose |
| :--- | :--- | :--- |
| **Operations Cockpit Web UI** | `http://localhost:5173` | React 19 UI (OIDC sign-in + all operational screens) |
| **Operations Cockpit API** | `http://127.0.0.1:8000` | Pure HTTP FastAPI API + OpenAPI (`/docs`) |
| **Local Utility Simulators** | `http://127.0.0.1:9100` | Simulated HES (Landis+Gyr, Itron, Zonos, Siemens), MDM, SAP IS-U & OMS |
| **Temporal Web UI (Debug Only)** | `http://localhost:8233` | Optional dev debugging (`pnpm debug:temporal`); operators use `/workflows` in Cockpit UI |
| **Temporal Server (gRPC)** | `localhost:7233` | Durable workflow orchestration server |
| **PostgreSQL 16** | `localhost:5432` | Operational DB (`integrena` / `integrena_local`) |
| **RustFS (S3)** | `http://localhost:9000` (Console `9001`) | Bronze raw XML/CSV, Silver Parquet, Quarantine Parquet (`rustfsadmin` / `rustfsadmin`) |
| **Local Dev Keycloak (OIDC)** | `http://localhost:8088` | Local-only OIDC identity provider (`admin` / `admin_local`, never deployed in customer cells) |
| **Redpanda (Kafka)** | `localhost:19092` (Schema Registry `18081`) | Local Kafka-protocol broker for storm outage & AMI streaming |
| **SFTPGo (Local SFTP)** | `localhost:2022` (Admin UI `8085`) | Local SFTP drop server for HES file ingestion |
| **OpenObserve (Optional `--full`)** | `http://localhost:5080` (OTLP `:4317` / `:4318`) | OTLP-first technical observability (`root@integrena.local` / `integrena_local`) |

---

## 2. Start Local Infrastructure, Migrate & Seed (1 Command)

Start core local Docker infrastructure (PostgreSQL 16, Temporal, RustFS, Keycloak, Redpanda), wait until every container and the Keycloak OIDC realm are healthy, apply Alembic migrations, and idempotently seed realistic utility data:

```bash
pnpm infra:up
```

*(Idempotent: if the local Utility Cell is already running and healthy, `pnpm infra:up` prints status and exits immediately with zero restarts. Omits optional ClickHouse, Polaris, and OpenObserve to keep RAM/CPU usage low — use `pnpm infra:up:full` when you need the full OLAP + OpenObserve stack.)*

> **Restart or clean-slate reset (optional):**
> - Restart containers without wiping data: `pnpm infra:restart`
> - Wipe all Docker volumes and run a fresh bootstrap: `pnpm bootstrap`

`pnpm infra:up` (via `pnpm db:seed`) idempotently populates:
- PostgreSQL operational tables (`meter_assets`, `batch_manifests`, `extraction_jobs`, `extraction_slices`, `delivery_ledger`, `outages`, `service_orders`, `work_orders`, `connections`, `connection_entities`, `sync_runs`, `trace_events`, `audit_log`, `notification_*`)
- RustFS bucket `integrena-data` with Bronze raw XML/gzip drops, Silver Parquet intervals, and Quarantine Parquet rows
- Local dev mTLS certificates & mounted secrets under `/tmp/integrena-secrets`

---

## 3. Start All Application Processes (1 Command)

Start all 4 local processes together under Turborepo's interactive TUI (runs a `<1s` preflight verifying `.venv`, `.env`, `INTEGRENA_SECRETS_DIR`, and all core infra ports, then builds `@integrena/ui` before starting Vite):

```bash
pnpm dev
```

This launches:
1. **Utility Simulators (`@integrena/sims`)** on `http://127.0.0.1:9100`
2. **Operations Cockpit FastAPI API (`@integrena/api`)** on `http://127.0.0.1:8000`
3. **Unified Temporal Worker (`@integrena/worker`)** covering `critical`, `default`, `batch`, and `egress.*` queues *(in production Kubernetes, run isolated pods per tier via `python -m worker temporal --tier critical|default|batch`, `python -m worker temporal --egress <connection_slug> --max-rps <rps>`, or `python -m worker stream --trigger outage_telemetry`)*
4. **Operations Cockpit Web UI (`@integrena/web`)** on `http://localhost:5173`

Targeted workflows when working on a subset of the stack:
- `pnpm status` — live `UP`/`DOWN` check for every infrastructure and dev application port
- `pnpm dev:backend` — start only API, Worker, and Simulators
- `pnpm ui` — start only the Cockpit Web UI
- `pnpm --filter @integrena/api dev` — start a single service in isolation

---

## 4. Sign In to the Operations Cockpit

Open **`http://localhost:5173`** in your browser. You will be redirected to local Keycloak (`http://localhost:8088/realms/integrena`).

Use any of the 3 pre-configured dev accounts (password for all three: **`integrena123`**):

| Role | Email / Username | Org Scope | Capabilities to Verify |
| :--- | :--- | :--- | :--- |
| **Full Admin** *(start here)* | `admin@utility.local` | `opco_root` | All read screens, Connections CRUD, Discover & Sync, Workflows Cancel/Terminate & Schedule controls, 4-Stage Replay execution, Alert Rules, Audit Log |
| **Operator** | `operator@utility.local` | `div_north` | Preview replays, reprocess quarantine, Connections create/test/sync, Workflows Cancel & Schedule Trigger/Pause/Resume, Retry failed notifications; **cannot** Terminate workflows, execute admin replay, or delete connections |
| **Viewer** | `viewer@utility.local` | `div_south` | Read-only across all screens; mutation/replay/sync/workflow-control/alert-rule actions disabled or hidden; `/audit-log` restricted |

---

## 5. End-to-End Manual Test Scenarios

### Scenario A — Health Overview & Visual Pipelines (`/`)
1. Verify 24h KPI cards (interval completeness, open outages, failed deliveries, quarantined rows) load without errors.
2. Verify the 3 declarative Utility Cell pipeline cards render with live 24h stage counters.

### Scenario B — Self-Service Connections, Discovery & On-Demand Sync (`/connections`)
1. Confirm **Active Connections** cards show endpoint URLs, test status, and X.509 mTLS certificate status.
2. Switch to the **Connector Directory** tab and filter by category (`HES`, `MDM`, `ERP`, `OMS`, `GENERIC`).
3. Click **New Connection** (`/connections/new`):
   - Choose vendor `SAP IS-U` (`sap_isu`), protocol `REST`, endpoint `http://127.0.0.1:9100/enterprise`, auth type `NONE`, and a unique slug (e.g., `sap-local-test`).
   - Submit and confirm redirect to the new connection detail page.
4. On the Connection Detail page (`/connections/<id>`):
   - Click **Test Connection** → verify `HEALTHY` banner (`HTTP 200 OK`).
   - Click **Discover Entities** → select `MeterAssets`, `ServiceOrders`, and `WorkOrders` → save.
   - Click **Sync Now** on `MeterAssets` → open **Sync Runs** tab and verify the run completes with `3 / 3 / 0` (Fetched / Synced / Failed) and advances the cursor.
   - Open **Workflows (`/workflows`)** directly inside Integrena and verify `energy.ConnectionEntitySyncWorkflow` completed cleanly with its step timeline.

### Scenario C — Temporal Schedules & Webhook Mode (`/connections/<id>`, `/workflows`)
1. Change `ServiceOrders` sync mode from `MANUAL` to **`SCHEDULED`** with cadence **`15m`**.
2. Verify the **`Temporal Schedule Active`** badge appears on the entity card.
3. Open **Workflows (`/workflows`) → Schedules** and confirm the schedule exists, targets `energy.ConnectionEntitySyncWorkflow`, and supports **Trigger Now** / **Pause** / **Resume**.
4. Change `WorkOrders` sync mode to **`WEBHOOK`**:
   - Verify the UI enforces entering a `secret_store` key (`webhook_secret_ref`) before saving (fail-closed HMAC-SHA256 verification).
   - Enter a secret ref present in `/tmp/integrena-secrets` and click **Save Webhook Secret**.

### Scenario D — Data Explorer & 4-Stage Record Pipeline (`/explorer`)
1. Open **Data Explorer (`/explorer`)** and verify all 4 entity tabs (**Meters**, **Service Orders**, **Work Orders**, **Clean Intervals**).
2. Search for `LG-900201` (newly synced in Scenario B) or `MTR-LG-10001` (seeded) and verify literal underscore/substring search works accurately.
3. Click **Inspect Pipeline** on any record (`/explorer/<entityType>/<recordId>`):
   - Verify all 4 stages render (**Source → Bronze/Raw → Silver/Canonical → Downstream Egress**).
   - For a record with a failed egress delivery, click **Replay Stage 3** → click **Preview Blast Radius** → enter an incident reason → click **Execute Replay**.
   - Confirm `energy.ReplayWorkflow` executes in **Workflows (`/workflows`)** with its full execution timeline.

### Scenario E — AMI Batches, Bronze Raw Snippets & Quarantine (`/batches`, `/quarantine`)
1. Open **AMI Batches (`/batches`)** and confirm zero-loss accounting (`raw = valid + quar + dup`) and **ZERO-LOSS OK** badges.
2. Click **Raw** to inspect the raw Bronze XML byte-range snippet drawer.
3. Click **Silver** on a normalized batch to deep-link into `/explorer?entityType=silver_interval&batchId=<id>`.
4. Click **Quarantine** on a batch with quarantined rows, inspect plain-English Pre-VEE remediation hints, and test **Reprocess Quarantine** (with an incident reason).

### Scenario F — Lineage Search, Audit Log & RBAC (`/lineage`, `/audit-log`)
1. Open **Lineage Search (`/lineage`)** and search by correlation ID (`corr-mdm-local-001`) or meter serial (`MTR-LG-10001`).
2. Open **Audit Log (`/audit-log`)** as `admin@utility.local`:
   - Confirm every connection mutation, sync trigger, checkpoint reset, and replay is logged with actor, reason, and metadata.
   - Test filtering by action (`REPLAY_EXECUTE`, `CONNECTION_CREATE`, `CONNECTION_SYNC_TRIGGER`, etc.).
3. Sign out and sign back in as `viewer@utility.local` (`integrena123`):
   - Verify `/audit-log` shows **Access Restricted** (`SECURITY_AUDITOR` required).
   - Verify replay/sync/connection write actions are disabled/hidden.

### Scenario G — Notification Center & Storm Coalescing (`/notifications`)
1. Verify the **Header Bell** shows the unread badge count and opens the quick-view popover.
2. Open **Notifications (`/notifications`)**:
   - **Inbox:** Confirm `[CRITICAL] Feeder FDR-NORTH-12 Outage Escalated to OMS` shows `+42 suppressed storm duplicates`, test **Mark Read**, **Acknowledge**, and deep-link **Inspect**.
   - **Delivery Log:** Verify the failed PagerDuty delivery row and test **Retry** (as `operator` or `admin`).
   - **Alert Rules (Admin):** Verify Slack/Teams/PagerDuty enforce `secret_ref` (zero secrets in DB) and click **Send Test Alert**.
   - **My Preferences:** Confirm safety-critical mandatory alerts remain locked while optional alerts toggle cleanly.

### Scenario H — Native Workflows & Schedules Operations (`/workflows`)
1. Open **Workflows (`/workflows`)** from the left sidebar (verify sidebar follows the primary order: **Dashboard**, **Connections**, **Workflows**, **Data**, **Notifications**).
2. In the **Executions** tab:
   - Filter executions by status (`RUNNING`, `COMPLETED`, `FAILED`), workflow type (`energy.ConnectionEntitySyncWorkflow`, `energy.ReplayWorkflow`, `platform.NotificationDispatchWorkflow`), task queue (`critical`, `default`, `batch`), and workflow ID prefix.
   - Click any execution to open **`/workflows/<workflowId>`** and verify the chronological step timeline (step kind, status, attempt count, duration, and scrubbed error messages with zero raw credentials).
   - For an active workflow, verify **Cancel** (Operator/Admin) and **Terminate** (Admin only, requiring an incident reason recorded in `/audit-log`).
3. In the **Schedules** tab:
   - Verify active Temporal schedules appear with cadence, pause state, and next run timestamp.
   - Test **Trigger Now**, **Pause** (with note), and **Resume**, then confirm every mutation appears in `/audit-log`.
4. Sign in as `viewer@utility.local` and verify `/workflows` is strictly read-only (Cancel/Terminate/Pause/Resume/Trigger controls disabled or hidden).

---

## 6. Troubleshooting & Quick Checks

| Symptom | Command / Fix |
| :--- | :--- |
| Check which local infra or app ports are UP/DOWN | `pnpm status` |
| Restart Docker infra containers cleanly (keeps DB/RustFS data) | `pnpm infra:restart` |
| Tail Docker container logs (Keycloak, Temporal, RustFS, Postgres) | `pnpm infra:logs` |
| `pnpm dev` preflight fails on missing secrets or stale DB schema | `pnpm infra:up` (or `pnpm bootstrap` for a clean volume wipe) |
| Need low-level Temporal protobuf history for developer debugging | `pnpm debug:temporal` → open `http://localhost:8233` |

---

## 7. Shutting Down Cleanly

1. Stop `pnpm dev` with `Ctrl+C` (Turborepo cleanly terminates all 4 local processes).
2. Stop all Docker containers to reclaim memory and CPU:

```bash
pnpm infra:down
```
