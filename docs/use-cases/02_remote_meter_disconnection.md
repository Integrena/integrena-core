# Use Case 02 — Credit-Driven Remote Meter Disconnection (Multi-HES, Multi-Transport, DB Policy Driven)

## Goal
Safely orchestrate bulk credit-driven remote smart-meter disconnections requested by a Meter Data Management (MDM) system across multiple Head-End Systems (HES — both synchronous and asynchronous, REST and Kafka), strictly enforcing **DB-configurable business windows, happy-hour blackouts, utility holidays/moratoriums, live CIS payment rechecks, and life-support / safety blocks** with zero lost commands, zero duplicate disconnects, and full end-to-end auditability.

---

## How It Works (In Simple Terms)

When customers have overdue unpaid bills, MDM sends Integrena a batch of meters to disconnect remotely. Disconnecting power is safety-critical and heavily regulated — Integrena must never cut power to a hospital or life-support home, never disconnect during a holiday, weekend, or "happy hour" blackout, and never disconnect someone who just paid their bill 5 minutes ago.

1. **MDM submits a disconnect batch (Upstream External System):** MDM sends a batch of 1 to 10,000+ meters over either **Inbound Webhook** (signed HMAC/Bearer/mTLS) or **Kafka / Redpanda** — specifying whether it wants **all results in one final summary** (`AGGREGATED_FINAL`) or **each meter reported as soon as HES finishes** (`STREAMING`).
2. **Intake & durable batch creation (Integrena):** Integrena records the raw inbound request in `raw_event_audit`, creates durable `device_command_batches` and per-meter `device_commands` rows, and starts one **`energy.RemoteDisconnectBatchWorkflow`** on Temporal's `default` lane.
3. **Wait for an allowed business window (Integrena):** The workflow reads the active named **Remote Disconnection Policy** from PostgreSQL (`policies`) and the **Utility Holiday & Moratorium Calendar** (`utility_calendar_events`). If it is currently outside business hours, a weekend, Friday afternoon cutoff, a **Happy Hour blackout**, a **Public Holiday / Festival**, the **day before a holiday**, or an active **Weather Moratorium**, Temporal durably pauses until the next allowed window opens — or expires the batch cleanly if the TTL passes first.
4. **Live safety & payment recheck (Integrena ↔ CIS):** Right before calling any HES, Integrena evaluates every meter in strict priority order:
   - **Hard Safety Blocks (never override):** Life-support medical premises, critical infrastructure (hospitals/emergency), feeder moratorium, active billing dispute/payment plan, or active power outage on the meter.
   - **Live CIS Balance Check (fail-closed):** Calls SAP IS-U / CIS live. If the customer just paid, the meter is skipped (`SKIPPED_PAYMENT_RECEIVED`). If CIS is unreachable, the meter fails closed (`FAILED_CIS_UNAVAILABLE`) — Integrena never guesses.
   - **Meter State & HES Binding:** Verifies the meter is energized and resolves which HES vendor (Itron, Landis+Gyr, Siemens, ZONOS) and protocol (REST or Kafka) owns it.
5. **Rate-paced multi-HES execution (Integrena ↔ HES):** Integrena groups eligible meters by HES vendor and dispatches them within each HES's configured commands-per-minute rate cap:
   - **Synchronous HES (e.g., Itron):** Returns an immediate success or relay-fault outcome on the same call.
   - **Asynchronous HES (e.g., Landis+Gyr / Kafka):** Returns `ACCEPTED` immediately; the workflow waits for async completion signals (via Webhook or Kafka) until all meters settle or TTL expires.
   - **TTL Expiry & Late Callbacks:** Any meter still waiting when TTL expires is marked `EXPIRED`, Integrena sends a best-effort cancel to HES, and if HES still reports back later, Integrena audits it in `late_callback_json` without corrupting the terminal record.
6. **Report back to MDM (Downstream External System):** Integrena sends idempotent callbacks (Webhook or Kafka, recorded in `delivery_ledger`) either **as each meter completes (`STREAMING`)** or **once all meters are settled (`AGGREGATED_FINAL`)**.

---

## Architecture & System Boundaries

```mermaid
flowchart LR
    subgraph UPSTREAM["External Upstream Systems"]
        MDM_IN["MDM (Oracle / Itron EE)\nBulk Disconnect Request\n(Webhook or Kafka)"]
        CIS["CIS / Billing (SAP IS-U)\nLive Payment & Safety Check"]
    end

    subgraph INTEGRENA["Integrena Core (Our Platform)"]
        INGRESS["Universal Ingress Gateway\n(Webhook Routes) &\nGeneric Stream Bridge (Kafka)"]
        WF["Temporal Default Lane\nenergy.RemoteDisconnectBatchWorkflow"]
        POLDB[("PostgreSQL\npolicies (Generic Registry)\n& utility_calendar_events")]
        CMDDB[("PostgreSQL\nraw_event_audit,\ndevice_command_batches,\ndevice_commands & delivery_ledger")]
        MASTER[("PostgreSQL\nMaster Data & Meter Events\nmeter_assets, meter_hes_bindings,\ngrid_topology, meter_events")]
        UI["Operations Cockpit UI\nWorkflows (Policies) · Connections (Inbound Routes)\nData (Device Commands) · Deliveries"]

        INGRESS -->|"Start / Signal workflow"| WF
        POLDB -. "1. Business window, happy hours,\nholidays & safety rules" .-> WF
        MASTER -. "2. HES routing & open outage check" .-> WF
        WF -->|"3. Persist batch, per-meter rules & deliveries"| CMDDB --> UI
    end

    subgraph DOWNSTREAM["External Downstream Systems"]
        HES_SYNC["HES Sync (e.g. Itron)\nREST — Immediate Result"]
        HES_ASYNC["HES Async (e.g. Landis+Gyr)\nREST / Kafka — Async Callback"]
        MDM_CB["MDM Callback Receiver\n(Webhook or Kafka)\nAggregated or Streaming"]
    end

    MDM_IN -->|"Disconnect batch"| INGRESS
    WF <-->|"Live payment & life-support recheck"| CIS
    WF -->|"Rate-paced commands + cancel on expiry"| HES_SYNC
    WF -->|"Rate-paced commands + cancel on expiry"| HES_ASYNC
    HES_ASYNC -. "Async command result" .-> INGRESS
    WF -->|"Final or streaming outcome callbacks"| MDM_CB
```

---

## Policy & Safety Evaluation Order (Deterministic)

Every policy is created and managed in the generic **Platform Policy Registry** (`policies` table) under the **`Remote Disconnection Policy`** (`energy.remote_disconnect`) type. Utilities can create multiple named policies (for example, *Residential Credit Disconnect*, *Commercial C&I Credit Disconnect*, *Prepaid Disconnect*).

| Priority | Rule Check | Outcome Status & Reason Code |
| :--- | :--- | :--- |
| **1. Window Gate** | Allowed weekdays, local start/end window, Friday cutoff, Happy Hour blackouts, Utility Holidays, Day-before-Holiday, Utility-wide Moratorium (re-checked before every Stage 4 chunk) | Pauses workflow until next open window (or `EXPIRED` / `EXPIRED_BEFORE_WINDOW` if TTL passes) |
| **2. Life Support** | `block_life_support` enabled and canonical Consumer OR live CIS flagged life-support | `BLOCKED` (`BLOCKED_LIFE_SUPPORT`) |
| **3. Critical Infrastructure** | `block_critical_consumers` enabled and canonical Consumer OR live CIS flagged critical | `BLOCKED` (`BLOCKED_CRITICAL_CONSUMER`) |
| **4. Feeder Moratorium** | `block_moratoriums` enabled and active feeder-scoped moratorium on meter's feeder | `BLOCKED` (`BLOCKED_FEEDER_MORATORIUM`) |
| **5. Live CIS Availability** | `require_payment_recheck` enabled and live CIS lookup failed or omitted account | `FAILED` (`FAILED_CIS_UNAVAILABLE` — fail closed) |
| **6. Active Dispute / Plan** | `block_active_dispute` enabled and live CIS reports dispute or payment plan | `BLOCKED` (`BLOCKED_ACTIVE_DISPUTE`) |
| **7. Live Payment Recheck** | `require_payment_recheck` enabled and live CIS confirms balance paid in full | `SKIPPED` (`SKIPPED_PAYMENT_RECEIVED`) |
| **8. Already Disconnected** | Canonical meter lifecycle status is already `DISCONNECTED` | `SKIPPED` (`SKIPPED_ALREADY_DISCONNECTED`) |
| **9. Meter Energized** | Canonical meter lifecycle status is not `ENERGIZED` | `SKIPPED` (`SKIPPED_METER_NOT_ENERGIZED`) |
| **10. Active Outage** | `block_active_outage` enabled and open/escalated outage exists on meter | `BLOCKED` (`BLOCKED_ACTIVE_OUTAGE`) |
| **11. HES Binding & Relay** | Active `MeterHesBinding` exists and meter hardware supports a remote disconnect contactor relay | `FAILED` (`FAILED_NO_HES_BINDING` / `REJECTED_NO_DISCONNECT_RELAY`) |
| **12. HES Execution** | Sync or Async dispatch to HES (REST or Kafka via `egress.<vendor>` bulkhead lane) | `SUCCEEDED` (`HES_DISCONNECTED`), `FAILED` (`FAILED_RELAY_FAULT` / `REJECTED_NO_DISCONNECT_RELAY` / `FAILED_COMM_ERROR`), `EXPIRED` (`EXPIRED_AWAITING_HES`), or `CANCELLED` (`CANCELLED_BY_OPERATOR`) |

---

## Where Data Is Stored

| Stage | Storage System | Exact Table / Topic | What Is Stored |
| :--- | :--- | :--- | :--- |
| **1. Inbound Request & Async Callbacks** | **PostgreSQL 16 (+ RustFS Bronze)** | **`raw_event_audit`** | Immutable raw MDM batch request & HES async callback receipts (scrubbed JSONB or Claim-Check Bronze URI). |
| **2. Named Policies** | **PostgreSQL 16** | **`policies`** | Generic Platform Policy Registry storing named, versioned policies (`policy_type = 'energy.remote_disconnect'`, validated `config_json`, `version`, `is_active`). |
| **3. Holidays & Moratoriums** | **PostgreSQL 16** | **`utility_calendar_events`** | Utility-wide and feeder-scoped public holidays, festivals, and extreme-weather moratoriums. |
| **4. Inbound Webhook Routes** | **PostgreSQL 16** | **`webhook_endpoints`**, **`webhook_event_routes`** | Clean `/api/v1/ingress/{slug}` endpoints, dual-slot secret rotation, and `DATA`/`COMMAND` routing rules. |
| **5. Command Batches** | **PostgreSQL 16** | **`device_command_batches`** | Parent batch tracking source system, transport, response mode (`AGGREGATED_FINAL`/`STREAMING`), TTL, and live outcome counters. |
| **6. Per-Meter Commands** | **PostgreSQL 16** | **`device_commands`** | Durable per-meter execution record (`meter_serial`, `hes_vendor`, `status`, `outcome_reason_code`, full `rule_evaluation_json`, `late_callback_json`, and links to HES & MDM deliveries). |
| **7. Outbound HES & MDM Proof** | **PostgreSQL 16** | **`delivery_ledger`** | Two-Phase idempotent delivery receipts for every outbound HES command, HES cancel, and MDM callback (REST or Kafka). |
| **8. Kafka Streams (Optional)** | **Redpanda (Kafka)** | `energy.commands.inbound`, `energy.hes.commands.<vendor>`, `energy.hes.command_responses`, `energy.mdm.command_callbacks` | Event transport when MDM or HES communicates over Kafka instead of REST/Webhook. |
| **9. Workflow State & Timers** | **Temporal Server** | Workflow `energy.RemoteDisconnectBatchWorkflow` (`default` queue) | Durable window-wait timers, signal handling (`hes_command_result`, `payment_cleared`, `cancel_batch`), and full step-by-step execution history. |

---

## How Customers & Customer Support See Data and Pipeline Details

Everything is managed through the **Operations Cockpit** screens and buttons — no technical endpoints or SQL needed:

| What Support or Ops Needs to Do | Exact Click Path in the UI | What You See & Can Do |
| :--- | :--- | :--- |
| **Create or update disconnect rules & happy hours** | Left sidebar → **Integration → Workflows** → **`Policies`** tab → click **`Create Policy`** (or click any existing policy row) | Name your policy (e.g., *Residential Credit Disconnect*), pick **`Remote Disconnection Policy`**, configure timezone, allowed business days, start/end hours, Friday cutoff, **Happy Hour Blackouts** (`Add Interval`), safety switches (Life Support, Live CIS Payment Recheck, Active Outage), TTL, and per-HES rate cap, then click **`Create Policy`** or **`Save Policy`**. |
| **Add or remove holidays & weather moratoriums** | Left sidebar → **Integration → Workflows** → **`Policies`** tab → **Utility Holiday & Moratorium Calendar** section → click **`Add Calendar Event`** | Schedule utility-wide public holidays/festivals or feeder-specific weather moratoriums; remove expired ones with the trash icon (confirmed with an audit reason). Every change is automatically logged in **Operations → Audit Log**. |
| **Configure MDM / HES inbound webhook URL & routes** | Left sidebar → **Integration → Connections** → click the MDM or HES connection → **`Inbound Routes`** tab | Copy the full ingress URL, rotate signing secrets with zero downtime (**`Rotate Secret`**), toggle endpoint active state, and add or remove `DATA` and `COMMAND` event routes (**`Add Event Route`**). |
| **Inspect every meter's disconnect result & rule explanation** | Left sidebar → **Integration → Data** → select **`Device Commands`** → **click any meter row** | Full-page record detail with **Data** tab (status, exact reason code, `rule_evaluation_json`, `late_callback_json`, and clickable links to Meter, Service Point, Premise, Account, and Feeder) and **Pipeline** tab showing Stage 1 (Inbound MDM Request), Stage 2 (Temporal Workflow), and Stage 3 (HES Command + MDM Callback deliveries). |
| **Trace a full disconnect batch workflow** | Left sidebar → **Integration → Workflows** → filter by **Business Workflows** → click the **`Credit-Driven Remote Disconnection`** run row | Visual pipeline showing the inbound MDM batch, every Temporal step (window checks, CIS recheck, HES dispatch chunks, callbacks), and a clickable table of every meter in the batch. |
| **Inspect or replay outbound HES / MDM deliveries** | Left sidebar → **Operations → Deliveries** | View every outbound HES dispatch, cancel call, and MDM callback with HTTP/Kafka status, exact request/response payloads, and **`Replay`** for failed deliveries. |
| **Audit every policy & calendar change** | Left sidebar → **Operations → Audit Log** | Immutable trail of every `POLICY_CREATE`, `POLICY_UPDATE`, `POLICY_DELETE`, `CALENDAR_EVENT_CREATE`, `CALENDAR_EVENT_DELETE`, and `DISCONNECT_BATCH_CANCEL` action with actor, timestamp, and reason. |
