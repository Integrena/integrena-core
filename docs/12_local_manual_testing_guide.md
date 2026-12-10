# Local Manual Testing Guide

This guide walks through starting the Integrena Single-Tenant Utility Cell locally and manually verifying every end-to-end flow across the **Operations Cockpit UI**, **FastAPI Ops API**, **Temporal Workers**, **PostgreSQL 16**, **MinIO/RustFS**, and **Local Utility Simulators**.

All commands run from the repository root:

```bash
cd /Users/apple/engineering/integrena/integrena-core
```

---

## 1. Prerequisites & Environment Setup

Ensure `.env` matches `.env.example`:

```bash
cp .env.example .env
```

Key local service ports:

| Service | Local URL / Port | Purpose |
| :--- | :--- | :--- |
| **Operations Cockpit Web UI** | `http://localhost:5173` | React 19 UI (OIDC sign-in + all operational screens) |
| **Operations Cockpit API** | `http://127.0.0.1:8000` | Pure HTTP FastAPI API + OpenAPI (`/docs`) |
| **Local Utility Simulators** | `http://127.0.0.1:9100` | Simulated HES (Landis+Gyr, Itron, Zonos, Siemens), MDM, SAP IS-U & OMS |
| **Temporal Web UI** | `http://localhost:8233` | Inspect live workflows, schedules, and activity histories |
| **Temporal Server (gRPC)** | `localhost:7233` | Durable workflow orchestration server |
| **PostgreSQL 16** | `localhost:5432` | Operational DB (`integrena` / `integrena_local`) |
| **MinIO / RustFS (S3)** | `http://localhost:9000` (Console `9001`) | Bronze raw XML/CSV, Silver Parquet, Quarantine Parquet (`minioadmin` / `minioadmin`) |
| **Local Dev Keycloak (OIDC)** | `http://localhost:8088` | Local-only OIDC identity provider (never deployed in customer cells) |

---

## 2. Start Local Infrastructure (Docker)

Start only the core local infrastructure containers (omits optional ClickHouse, Polaris, and Grafana to keep RAM/CPU usage low):

```bash
pnpm cell:up
```

Wait ~15–20 seconds for PostgreSQL, Temporal, MinIO, and Keycloak to finish booting.

> **Clean-slate reset (optional):** If you have an older PostgreSQL volume from an earlier migration revision, wipe volumes first and restart:
> ```bash
> docker compose -f docker/docker-compose.local.yml --profile full down -v
> pnpm cell:up
> ```

---

## 3. Apply Migrations & Seed Realistic Utility Data

Run sequentially (one command at a time):

```bash
pnpm db:migrate
```

```bash
pnpm cell:seed
```

`pnpm cell:seed` idempotently populates:
- PostgreSQL operational tables (`meter_assets`, `batch_manifests`, `extraction_jobs`, `extraction_slices`, `delivery_ledger`, `outages`, `service_orders`, `work_orders`, `connections`, `connection_entities`, `sync_runs`, `trace_events`, `audit_log`)
- MinIO bucket `integrena-data` with Bronze raw XML/gzip drops, Silver Parquet intervals, and Quarantine Parquet rows
- Local dev mTLS certificates & mounted secrets under `/tmp/integrena-secrets`

---

## 4. Start the 4 Application Processes

Open 4 separate terminal tabs in `/Users/apple/engineering/integrena/integrena-core` and start one process per tab:

### Tab 1 — Local Utility Simulators (`http://127.0.0.1:9100`)
```bash
pnpm sims:dev
```

### Tab 2 — Operations Cockpit FastAPI Server (`http://127.0.0.1:8000`)
```bash
pnpm api:dev
```

### Tab 3 — Unified Temporal Worker (`critical`, `default`, `batch`, and `egress.*`)
```bash
pnpm worker:dev
```
*(In production Kubernetes, run isolated pods per tier via `python -m energy.workers --tier critical|default|batch` or `--egress <connection_slug> --max-rps <rps>`.)*

### Tab 4 — Operations Cockpit Web UI (`http://localhost:5173`)
```bash
pnpm web:dev
```

---

## 5. Sign In to the Operations Cockpit

Open **`http://localhost:5173`** in your browser. You will be redirected to local Keycloak (`http://localhost:8088/realms/integrena`).

Use any of the 3 pre-configured dev accounts (password for all three: **`integrena123`**):

| Role | Email / Username | Capabilities to Verify |
| :--- | :--- | :--- |
| **Full Admin** *(start here)* | `admin@utility.local` | All read screens, Connections CRUD, Discover & Sync, 4-Stage Replay execution, Reset Checkpoint, Audit Log |
| **Operator** | `operator@utility.local` | Preview replays, reprocess quarantine, Connections create/test/sync; **cannot** execute admin replay or delete connections |
| **Viewer** | `viewer@utility.local` | Read-only across all screens; mutation/replay/sync controls disabled or hidden |

---

## 6. End-to-End Manual Test Scenarios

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
   - Open **Temporal UI (`http://localhost:8233`)** and verify `energy.ConnectionEntitySyncWorkflow` completed cleanly with `energy.execute_connection_entity_sync`.

### Scenario C — Temporal Schedules & Webhook Mode (`/connections/<id>`)
1. Change `ServiceOrders` sync mode from `MANUAL` to **`SCHEDULED`** with cadence **`15m`**.
2. Verify the **`Temporal Schedule Active`** badge appears on the entity card.
3. Open **Temporal UI (`http://localhost:8233`) → Schedules** and confirm the schedule exists and targets `energy.ConnectionEntitySyncWorkflow`.
4. Change `WorkOrders` sync mode to **`WEBHOOK`**:
   - Verify the UI enforces entering a `secret_store` key (`webhook_secret_ref`) before saving (fail-closed HMAC-SHA256 verification).
   - Enter a secret ref present in `/tmp/integrena-secrets` and click **Save Webhook Secret**.

### Scenario D — Data Explorer & 4-Stage Record Pipeline (`/explorer`)
1. Open **Data Explorer (`/explorer`)** and verify all 4 entity tabs (**Meters**, **Service Orders**, **Work Orders**, **Clean Intervals**).
2. Search for `LG-900201` (newly synced in Scenario B) or `MTR-LG-10001` (seeded) and verify literal underscore/substring search works accurately.
3. Click **Inspect Pipeline** on any record (`/explorer/<entityType>/<recordId>`):
   - Verify all 4 stages render (**Source → Bronze/Raw → Silver/Canonical → Downstream Egress**).
   - For a record with a failed egress delivery, click **Replay Stage 3** → click **Preview Blast Radius** → enter an incident reason → click **Execute Replay**.
   - Confirm `energy.ReplayWorkflow` executes in **Temporal UI (`http://localhost:8233`)**.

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

---

## 7. Shutting Down Cleanly

1. Stop the 4 app processes with `Ctrl+C` in their terminal tabs.
2. Stop all Docker containers to reclaim memory and CPU:

```bash
pnpm cell:down
```
