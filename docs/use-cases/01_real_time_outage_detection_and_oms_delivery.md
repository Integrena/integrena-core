# Use Case 01 — Real-Time Outage Detection & OMS Delivery (`<5s` SLA)

## Goal
Verify that real-time Last-Gasp outage events emitted by a Head-End System (HES) flow end-to-end through Redpanda, Temporal (`critical` lane), PostgreSQL, and the Outage Management System (OMS) in **under 5 seconds** with **zero lost events**, **zero duplicate deliveries**, and automatic recovery when OMS is degraded.

---

## How It Works (In Simple Terms)

When smart meters lose power, the utility needs to know **which customer, transformer, and feeder** went down and alert the Outage Management System (OMS) in **under 5 seconds** — even if thousands of meters report at the same time or OMS is temporarily slow.

1. **Meter loses power (Upstream External System):** The HES (e.g., Landis+Gyr) sends a raw "Last-Gasp" outage event to Integrena's event stream (`Redpanda`).
2. **Fast intake (Integrena):** The **Outage Stream Bridge** picks up events in small micro-batches and triggers a high-priority Temporal workflow (**`energy.OutageBatchWorkflow`**) on the **`critical`** queue (physically isolated from heavy/slow batch jobs).
3. **Enrich with master data (Integrena):** The workflow looks up the meter in our synced PostgreSQL tables (`meter_assets`, `grid_topology`, `consumers`) to attach the exact **feeder, transformer, service point, and customer**.
4. **Save & display (Integrena):** Integrena audits the raw stream micro-batch in PostgreSQL (`raw_event_audit`, spilling oversized payloads to RustFS Bronze via Claim-Check), stores the normalized meter event (`event_category = 'OUTAGE'`) in PostgreSQL (`meter_events`), and records every OMS delivery attempt in the Two-Phase Delivery Ledger (`delivery_ledger`), making both immediately visible under **Integration → Data → Meter Events** and **Operations → Deliveries** in the Operations Cockpit.
5. **Reliable delivery (Downstream External System):** Integrena pushes the enriched outage to **OMS Core** with a unique idempotency key. If OMS is degraded (`503`), Temporal automatically retries until delivered — with **zero lost events** and **zero duplicates**.

---

## Architecture & System Boundaries

```mermaid
flowchart LR
    subgraph UPSTREAM["External Upstream System"]
        HES["HES (Smart Meter Head-End)\nhes_landis_gyr"]
    end

    subgraph INTEGRENA["Integrena Core (Our Platform)"]
        RP["Redpanda Event Stream\nenergy.outages.realtime"]
        BRIDGE["Generic Stream Bridge\n(worker stream)"]
        WF["Temporal Critical Lane\nenergy.OutageBatchWorkflow"]
        MASTER[("PostgreSQL\nMaster Data\nmeter_assets, grid_topology, consumers")]
        CONNDB[("PostgreSQL\nConnections Store\n(active OMS connection)")]
        OUTDB[("PostgreSQL\nraw_event_audit, meter_events & delivery_ledger")]
        UI["Operations Cockpit UI\nData (Meter Events) · Workflows · Lineage · Deliveries"]

        RP --> BRIDGE --> WF
        MASTER -. "1. Enrich meter + feeder" .-> WF
        CONNDB -. "2. Resolve OMS URL + auth" .-> WF
        WF -->|"3. Save outage + ledger"| OUTDB --> UI
    end

    subgraph DOWNSTREAM["External Downstream System"]
        OMS["OMS Core\nPOST /oms/core/oms/v1/outages"]
    end

    HES -->|"Last-Gasp alert"| RP
    WF -->|"4. Deliver (idempotent + auto-retry)"| OMS
```

---

## Where Data Is Stored

Every step of the outage pipeline persists to an explicit, auditable store:

| Stage | Storage System | Exact Table / Topic | What Is Stored |
| :--- | :--- | :--- | :--- |
| **1. Raw Intake Stream** | **Redpanda (Kafka)** | Topic `energy.outages.realtime` | Raw Last-Gasp JSON events from HES (buffered for bursts, replayed on crash). |
| **2. Malformed / Oversized** | **Redpanda (Kafka)** | Topic `energy.outages.realtime.dlq` | Corrupt or oversized frames rejected without blocking healthy events. |
| **3. Raw Batch Audit** | **PostgreSQL 16 (+ RustFS Bronze)** | **`raw_event_audit`** | Immutable inbound micro-batch audit receipt (`event_type = 'stream:energy.outages.realtime'`, scrubbed summary or `bronze_uri` Claim-Check pointer, status `NORMALIZED`/`QUARANTINED`/`FAILED`). |
| **4. Master Enrichment (Read)** | **PostgreSQL 16** | `meter_assets`, `grid_topology`, `service_points`, `consumers` | Authoritative meter → service point → transformer → feeder → customer lookup. |
| **5. Enriched Meter Events** | **PostgreSQL 16** | **`meter_events`** | Deduplicated, topology-enriched IEC 61968-9 meter events (`id`, `external_event_id`, `event_category = 'OUTAGE'`, `event_type_code`, `meter_serial`, `feeder_id`, `transformer_id`, `severity`, `status`, `detected_at_utc`, `resolved_at_utc`). |
| **6. OMS Delivery Proof** | **PostgreSQL 16** | **`delivery_ledger`** | Two-Phase delivery receipt for every OMS call (`target_system = 'oms'`, `idempotency_key`, `status`, `http_status_code`, `external_ack_id`, request/response JSON). |
| **7. Pipeline Execution & Retries** | **Temporal Server** | Workflow `energy.OutageBatchWorkflow` (`critical` queue) | Full step-by-step execution history, latencies, retry attempts, and failure stack traces. |

---

## How Customers & Customer Support See Data and Pipeline Details

Everything is accessible through the **Operations Cockpit** sidebar menus and buttons (with role-based access: `Viewer` = read-only, `Operator` = retry/replay, `Admin` = full control):

| What Support Needs to Check | Exact Click Path in the UI | What You See & Can Do |
| :--- | :--- | :--- |
| **See normalized outage data & linked OMS delivery** | Left sidebar → **Integration → Data** → select **Meter Events** → **click any row** | Normalized meter events table (`External Event ID`, `Category`, `Meter Serial`, `HES Vendor`, `Severity`, `Status`, `Feeder`, `Transformer`, local `Detected At`). Clicking any row opens its **Data** tab (fields + clickable Meter/Service Point/Premise/Account/Feeder) and **Pipeline** tab (`oms`, `DELIVERED`, `HTTP 202`, `oms-ack-*`). |
| **Check all outbound deliveries or replay a failed one** | Left sidebar → **Operations → Deliveries** *(filter by `oms`)* | Full delivery ledger across all downstream systems showing `Target (oms)`, `Status`, `HTTP / Attempts`, `Records`, `External ACK`, local `Created` time, and **`Replay`** on failed rows. |
| **Inspect pipeline steps & retry errors** | Left sidebar → **Integration → Workflows** → click **`Open`** on any **`energy.OutageBatchWorkflow`** row | Step-by-step **Execution Timeline** showing the **`critical`** queue, exact local start time, duration, retry count, and any transient `503` error messages from OMS. |
| **Check OMS connection health** | Left sidebar → **Integration → Connections** → **Active Connections** tab → click **`Utility OMS Core`** → click **`Test Connection`** | Confirms whether the downstream OMS system is reachable (`HEALTHY 200 OK`) or degraded (`503`). |
| **Check outage escalation alerts** | Click the **Bell icon** (top right) or left sidebar → **Overview → Notifications** | Real-time unread alert badge and inbox for critical outage escalations, with **`Inspect`**, **`Mark Read`**, and **`Acknowledge`** buttons. |

---

## Prerequisites

1. **Core stack and apps are running:**
   - `pnpm infra:up` (Postgres, Temporal, Redpanda, RustFS, SFTPGo, Keycloak)
   - `pnpm dev` (starts API `:8000`, Temporal Worker, **Generic Stream Bridge**, 10 Simulators `:9100`, and Cockpit UI `:5173` automatically — no separate stream terminal needed!)
2. **Master data already synced** (at minimum `meter_assets`, `grid_topology`, `service_points`, `consumers`).

---

## Step 1 — Create the Utility OMS Connection (One-Time Setup)

Integrena resolves its downstream OMS destination dynamically from the active **OMS Connection** in PostgreSQL (zero hardcoded endpoints).

1. In the left sidebar, click **Integration → Connections** (opens on **Connector Directory**).
2. Click **`Connect`** on **`Utility Outage Management System (OMS)`** and fill in:

| UI Field | Exact Value |
| :--- | :--- |
| **Connection Name** | `Utility OMS Core` |
| **Slug** | `oms-core` |
| **Category** | `OMS` |
| **Protocol** | `REST` |
| **Vendor Key** | `utility_oms` |
| **Endpoint URL** | `http://127.0.0.1:9100/oms/core` |
| **Auth Type** | `NONE` *(change from `API_KEY` to `NONE`)* |

3. Click **`Save & Continue`**, then click **`Test Connection`** and confirm **`HEALTHY (200 OK)`**.

---

## Step 2 — Reset Simulator Counters (Clean Baseline)

Start from clean simulator counters so reconciliation counts match only this test run:

```bash
uv run python -m simulators.control.cli reset
uv run python -m simulators.control.cli status
```

Confirm `oms_core` shows `oms_outages_received: 0` and `hes_landis_gyr` shows `outages_emitted: 0`.

---

## Step 3 — Trigger a Critical Outage Burst

Switch `hes_landis_gyr` to `CRITICAL` load (high-volume Last-Gasp outage burst) and fire one deterministic tick:

```bash
uv run python -m simulators.control.cli set hes_landis_gyr --load CRITICAL --health HEALTHY
uv run python -m simulators.control.cli tick hes_landis_gyr
```

---

## Step 4 — Verify in the Operations Cockpit UI & PostgreSQL

1. **Integration → Data → Meter Events (Data + Pipeline in one place):**
   - In the left sidebar, click **Integration → Data**, and select **Meter Events** from the entity dropdown.
   - Confirm the new outage rows appear with `External Event ID`, `Category` (`OUTAGE`), `Meter Serial`, `HES Vendor`, `Severity`, `Status`, `Feeder`, `Transformer`, and exact local `Detected At` time (`DD MMM YYYY, HH:MM:SS`).
   - **Click any meter event row** to inspect its **Data** tab (record fields + clickable linked Meter/Service Point/Feeder) and **Pipeline** tab (**Outbound Deliveries** showing **`oms`**, **`DELIVERED`**, `HTTP 202`, `oms-ack-*`).
2. **Operations → Deliveries:**
   - In the left sidebar, click **Operations → Deliveries** and filter by `oms`.
   - Confirm **`oms`** deliveries show **`DELIVERED`**, `202 · 1x`, `Records`, and an `oms-ack-*` receipt.
3. **Integration → Workflows:**
   - In the left sidebar, click **Integration → Workflows**.
   - Confirm **`energy.OutageBatchWorkflow`** completed on the **`critical`** queue, and click **`Open`** on a row to inspect its **Execution Timeline**.
4. **Optional — Direct PostgreSQL Check:**
   ```bash
   docker compose -f docker/docker-compose.local.yml exec -T postgres psql -U integrena -d integrena -c "
   SELECT id, event_category, meter_serial, feeder_id, transformer_id, severity, status, detected_at_utc FROM meter_events ORDER BY detected_at_utc DESC LIMIT 10;
   SELECT id, target_system, status, http_status_code, external_ack_id, record_count, created_at_utc FROM delivery_ledger WHERE target_system = 'oms' ORDER BY created_at_utc DESC LIMIT 10;
   "
   ```

---

## Step 5 — Verify Zero-Loss & `<5s` SLA Reconciliation

Run the simulator reconciliation check:

```bash
uv run python -m simulators.control.cli reconcile
```

### Pass Criteria
| Field | Expected |
| :--- | :--- |
| `outages_emitted == oms_outages_received` | Exact match (`> 0`) |
| `zero_duplicates_verified` | `true` |
| `healthy_reconciliation` | `true` |
| `max_detection_latency_ms` | `< 5000` (`< 5s` SLA) |

---

## Step 6 — Test Degraded OMS Recovery (Chaos Test)

Simulate an unstable OMS returning transient `503` errors, then fire another outage burst:

```bash
uv run python -m simulators.control.cli set oms_core --health DEGRADED
uv run python -m simulators.control.cli tick hes_landis_gyr
```

Wait ~5–10 seconds for Temporal retries to complete, then restore OMS health and reconcile:

```bash
uv run python -m simulators.control.cli set oms_core --health HEALTHY
uv run python -m simulators.control.cli reconcile
```

### Pass Criteria
- Transient `503` responses are retried automatically by `energy.OutageBatchWorkflow`.
- Final `oms_outages_received` still equals `outages_emitted`.
- `zero_duplicates_verified: true` (`duplicate_attempts == 0` on OMS Core).

---

## Step 7 — Cleanup

Reset simulator load back to normal when finished:

```bash
uv run python -m simulators.control.cli reset
```
