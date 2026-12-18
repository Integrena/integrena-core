# 06 — Energy Operations Cockpit UI (`web`) & FastAPI Control API (`api`)

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Apps:** `core/services/api` (FastAPI, Python 3.13) + `core/services/web` (React 19, TypeScript, TanStack Router/Query/Table, Tailwind CSS v4, Radix UI + shadcn)

---

## 1. Core UI Philosophy: Operate the Grid — Never Click-Ops Integrations

In Integrena, integrations are **engineered in Git**, while the Web UI is a **purpose-built Energy Operations & Regulatory Audit Cockpit** deployed into every Single-Tenant Utility Cell:

* **What `web` DOES:** Global <2s Support Search & Plain-English Diagnosis, Live Visual Pipeline Graph (with per-stage counts & payload inspection via S3 Byte-Range GET / ClickHouse), Live HES Slice Progress, Meter-to-MDM Lineage Waterfall, Quarantine/Pre-VEE Workbench, **Surgical 4-Stage Replay + Dry-Run Preview Diff** (see [09_transactional_sync_support_and_reuse_map.md](./09_transactional_sync_support_and_reuse_map.md)), Storm Outage Monitoring, and Connection/mTLS Certificate Health. *(Reuses ~80% of existing `@soopa/ip-ui` pipeline, trace, payload inspector, and replay UI components.)*
* **What `web` NEVER DOES:** No drag-and-drop workflow builder, no browser Python IDE, no dynamic Blueprint card explosion, and no mutable production business rules outside Git/CAB governance.

---

## 2. Core Operator Screens (`core/services/web`)

| Screen | Primary Utility Persona | Key Capabilities |
| :--- | :--- | :--- |
| **1. Grid Integration Health (`/`)** | Grid Ops / Integration Lead | Live KPI strip: 24h Interval Completeness (`99.94%`), Storm Outage P99 Latency (`1.4s / 5s SLA`), Active Extraction Jobs, Quarantined Rows Pending, Per-HES Circuit-Breaker & Kafka Lag badges. |
| **2. Extraction Jobs & Slice Tracker (`/extractions`, `/extractions/$jobId`)** | AMI Operations Analyst | Live view combining PostgreSQL `extraction_jobs`/`extraction_slices` with Temporal `@workflow.query`: *"Job #8841 — 19/21 slices delivered, 1 waiting (Itron Jan 6), 1 failed (Landis Jan 3)"* with **1-Click Replay Slice** button. |
| **3. Meter Lineage & Audit Search (`/lineage`)** | Billing Ops / NERC Auditor | Instant search by `meter_serial`, `service_point_id`, `obis_code`, `correlation_id`, or `batch_id`. Renders complete 4-stage waterfall: **Bronze S3 File (`sha256`) → Silver Iceberg (or ClickHouse) Canonical Batch (reconciliation proof) → Temporal Execution → MDM/SAP Delivery Receipt (`external_ack_id`)**. |
| **4. Quarantine & Pre-VEE Workbench (`/quarantine`)** | Data Quality / VEE Analyst | Filter quarantined rows by `QuarantineReasonCode` (`UNKNOWN_METER_ASSET`, `AMBIGUOUS_DST_MISSING_OFFSET`, `NEGATIVE_CONSUMPTION_VALUE`, `UNSUPPORTED_UNIT_OR_OBIS`), stream preview directly from `quarantine.parquet` via DuckDB (or ClickHouse via `SilverReadingsQueryPort`), export CSV, and trigger **Reprocess Quarantine** once upstream asset/config is fixed. |
| **5. Canonical Data Explorer & Meter Events (`/explorer?entityKey=meter_events`)** | OMS / Dispatch Supervisor | Unified schema-driven table for `meter_events` (`OUTAGE`, `TAMPER`, `POWER_QUALITY`, `HARDWARE`, `COMMUNICATION`; `OPEN`, `ESCALATING`, `ESCALATED`, `RESOLVED`) grouped by **Feeder / Transformer** or individual meter, with inline 3-stage record pipeline inspection. |
| **6. Connections & Certificate Health (`/connections`)** | Utility IT / Security Admin | Read-only operational dashboard of configured HES/MDM/ERP endpoints (`config/*.yaml`), mTLS X.509 expiry countdowns (30d warning / 7d critical), OAuth2 token status, SFTP endpoint status, and connectivity smoke-test trigger. |

---

## 3. REST API Contract (`apps/api`)

All API routes are pure HTTP serving (zero background pollers or worker loops inside FastAPI lifespan). Every response uses explicit Pydantic DTOs translated from pure Application Use Case dataclasses.

| Method & Path | Required Role / Capability | Description |
| :--- | :--- | :--- |
| `GET /api/v1/health/overview` | `ops:viewer` | Aggregated 24h AMI completeness, bulkhead latency, active jobs, quarantine backlog |
| `GET /api/v1/pipelines` | `ops:viewer` | Returns registered static `PipelineGraphSpec` topologies overlayed with live per-stage counts, lag & error badges |
| `GET /api/v1/extractions` | `ops:viewer` | Paginated list of `extraction_jobs` filtered by `status`, `hes_vendor`, date range |
| `GET /api/v1/extractions/{job_id}` | `ops:viewer` | Full job detail + per-slice status + live Temporal `@workflow.query` progress |
| `POST /api/v1/extractions/{job_id}/slices/{slice_id}/replay` | `ops:replay_admin` | Stage 0 Replay: re-dispatches a single failed HES slice (audited) |
| `GET /api/v1/batches` | `ops:viewer` | Paginated `batch_manifests` with zero-loss reconciliation counts |
| `GET /api/v1/batches/{batch_id}/raw-snippet` | `ops:viewer` | Instant S3/MinIO Byte-Range GET (`?offset=...&length=...`) returning exact raw XML/JSON/CMEP snippet (~30 ms) |
| `GET /api/v1/batches/{batch_id}/quarantine` | `ops:viewer` | DuckDB/ClickHouse paginated query over `quarantine.parquet` with plain-English `remediation_hint` per reason code |
| `POST /api/v1/batches/{batch_id}/quarantine/reprocess` | `ops:operator` | Stage 2 Replay: launches `ReprocessQuarantineWorkflow` for resolved rows (audited) |
| `GET /api/v1/lineage/search` | `ops:viewer` | Global <2s Support Search (`?q=<meter_serial\|correlation_id\|service_point_id\|work_order_id\|ack_id>`) returning Unified Diagnosis Card + 4-stage waterfall |
| `POST /api/v1/replay/preview` | `ops:operator` | Read-only Dry-Run Preview Diff (Previous Silver/Wire vs. Replayed Silver/Wire) for Bronze, Quarantine, or Silver replays |
| `POST /api/v1/replay/execute` | `ops:replay_admin` | Surgical 4-Stage Replay (Source / Bronze / Quarantine / Silver) scoped to a full batch OR single `meter_serial` / `event_id` (audited) |
| `GET /api/v1/deliveries` | `ops:viewer` | Paginated `delivery_ledger` filterable by `target_system`, `status`, `correlation_id` |
| `POST /api/v1/deliveries/{delivery_id}/replay` | `ops:replay_admin` | Stage 3 Replay: re-drives a failed Silver → MDM/SAP delivery with new audit trail entry |
| `GET /api/v1/meter-events` | `ops:viewer` | Live & historical IEC 61968-9 meter event lifecycle table (`OUTAGE`, `TAMPER`, `POWER_QUALITY`, `HARDWARE`, `COMMUNICATION`; `OPEN`, `ESCALATING`, `ESCALATED`, `RESOLVED`) |
| `GET /api/v1/connections/health` | `ops:viewer` | Endpoint reachability, circuit-breaker state, and X.509 mTLS cert expiry status |
| `GET /api/v1/audit-log` | `security:auditor` | Immutable log of every operator action (replays, quarantine reprocesses, exports) |

---

## 4. Enterprise Identity, Hierarchical Local PDP AuthZ & Fail-Closed Security

Integrena cleanly separates **Authentication (Login)** from **Authorization (Permissions & Utility Hierarchy)**:

1. **Authentication (Provider-Agnostic Standard OIDC / SAML 2.0):**
   * Validates standard OIDC JWTs via cached JWKS (`OIDC_ISSUER_URL` + `OIDC_JWKS_URI`).
   * **Cloud / Enterprise Utilities:** Connects directly to the utility's existing **Microsoft Entra ID (Azure AD)** or **Okta** (zero extra IdP server to deploy or audit).
   * **Air-Gapped On-Prem / Local Dev:** Uses **Keycloak** (CNCF / Red Hat enterprise standard) — or any OIDC-compliant IdP (including Casdoor) with zero code changes.
2. **Authorization (Ported 4-Layer Local PDP + PostgreSQL `ltree` Hierarchy — Fail-Closed `503`):**
   * Reuses Soopa's battle-tested **4-Layer Local PDP** scoped to **1 Utility Org** with arbitrary internal utility hierarchy (**Operating Company → Region / Circle → Division → Sub-Division**), so Division A support engineers can inspect/replay Division A's meters without accessing Division B.
   * **Role Capabilities:**
     * **`ops:viewer`:** Read-only access to dashboards, slice tracker, meter lineage, and quarantine previews within assigned hierarchy scope.
     * **`ops:operator`:** Viewer permissions + trigger Quarantine reprocessing and connection smoke tests.
     * **`ops:replay_admin`:** Operator permissions + execute 4-Stage Surgical Replays (requires non-empty `reason` recorded in immutable audit log).
     * **`security:auditor`:** Read-only access to lineage, Bronze `sha256` proofs, and operator audit logs (zero mutation rights).
   * **Fail-Closed Guarantee:** Any IdP JWKS outage or Local PDP unavailability returns `503 AUTHZ_UNAVAILABLE` — never silently degrading to open access.
3. **Frontend Engineering Standards (`core/services/web`):**
   * Strict Hexagonal layering: `domain/` → `ports/` → `adapters/http/` (Zod schema validation on all API responses) → `application/` (TanStack Query hooks) → `presentation/` (React 19 + Radix UI + shadcn).
   * Verified on every PR via `tsc --noEmit`, `oxlint`, `vitest run`, and `pnpm build`.
