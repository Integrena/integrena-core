# AI Coding Context, Live Metadata MCP & Governance Architecture (`integrena-core`)

**Status:** Planned (Future Implementation Blueprint)  
**Target Audience:** Platform Engineers, Solution Engineers, and AI Coding Agents (**Codex, Antigravity, Claude Code, Cursor**)

---

## 1. Purpose & Outcomes

When Solution Engineers build new customer workflows, entity mappings, and connector integrations using AI coding assistants (**Codex, Antigravity, Claude Code, Cursor**), the AI needs three concrete capabilities to produce production-grade code on the first pass:

1. **Architectural & Pattern Fluency:** Authoritative repo-native instructions and skills so generated code follows `integrena-core` Temporal, Canonical, and Hexagonal standards automatically.
2. **Live Utility Cell Metadata Context:** Zero-lag access via **Model Context Protocol (MCP)** to live Canonical schemas, discovered source connection schemas, Lakehouse tables, registered workflows, and PII classifications.
3. **Deterministic Governance & Verification:** Automated static, dependency, security, and replay checks plus PII/lineage metadata enforcement across both local IDE workflows and CI.

---

## 2. Target Architecture Overview

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│                 AI Coding Tools (Codex, Antigravity, Claude, Cursor)         │
└───────────────┬──────────────────────────────────────────┬───────────────────┘
                │ 1. Reads Repo Rules & Skills             │ 2. Calls MCP Tools
                ▼                                          ▼
┌───────────────────────────────┐      ┌───────────────────────────────────────┐
│ .agents/ Rules & Skills       │      │ Integrena Catalog MCP (Read-Only)     │
│ • AGENTS.md                   │      │ • Canonical Schema & Relationship API │
│ • skills/solution-engineer/   │      │ • Live Connection Discovery Schemas   │
│ • skills/architect, reviewer  │      │ • Iceberg/Polaris Table Metadata      │
└───────────────┬───────────────┘      │ • PII & Authz Capability Registry     │
                │                      │ • WorkflowCatalog & Activity Registry │
                │                      └───────────────────┬───────────────────┘
                │ 3. Verifies Code Changes                 │ Reads Live Metadata
                ▼                                          ▼
┌───────────────────────────────┐      ┌───────────────────────────────────────┐
│ Static & Replay Quality Gates │      │ Utility Cell Sources of Truth         │
│ • tach check (module DAG)     │      │ • PostgreSQL (GEM, Topology, strace)  │
│ • mypy (strict typing)        │      │ • Polaris / Apache Iceberg REST       │
│ • ruff + semgrep rules        │      │ • WorkflowCatalog (@workflow_tier)    │
│ • replay_gate + pytest        │      └───────────────────┬───────────────────┘
└───────────────────────────────┘                          │
                                                           │ 4. Enterprise Interop
                                                           ▼
                                       ┌───────────────────────────────────────┐
                                       │ External Enterprise Governance (Opt.) │
                                       │ • OpenLineage Event Emitter           │
                                       │ • External OpenMetadata MCP Bridge    │
                                       └───────────────────────────────────────┘
```

---

## 3. Pillar 1 — Solution Engineer AI Skills & Playbooks (`.agents/`)

Extend `.agents/` so every coding assistant receives consistent, actionable instructions for designing and implementing workflows:

1. **Add `solution-engineer` Skill (`.agents/skills/solution-engineer/SKILL.md`):**
   - **Free-form Temporal Modeling:** How to author `@workflow_tier` Temporal workflows and `@activity_tier` activities for:
     - Transactional app-to-app syncs (webhooks, scheduled pulls, initial cursor-based backfills).
     - Command-driven scatter/gather flows (parent + child workflows with bounded history).
     - High-volume data pipelines (`solutions/energy/ami` Polars/DuckDB via Claim-Check Parquet URIs).
     - High-burst telemetry (`@stream_trigger` declarative micro-batch workflows routed to `critical` workers via `apps/worker`).
   - **DTO & Contract Conventions:** When to add `@dataclass(frozen=True)` contracts in `contracts/` vs. reusing platform `StreamBatchWorkflowInput` / `StreamBatchWorkflowOutcome`.
   - **Execution Lane Selection:** Explicit guidance on assigning `CRITICAL`, `DEFAULT`, `BATCH`, and `egress.<slug>` queues.
   - **Mandatory Error & Idempotency Patterns:** `Result[T, E]`, `TwoPhaseDeliveryExecutor`, `global_entity_map` crosswalks, and `raise_temporal_for_domain_error`.

2. **Cross-Tool Instruction Entrypoints:**
   - Maintain `.agents/AGENTS.md` as the Single Source of Truth, with thin root tool pointers (`AGENTS.md` / `CLAUDE.md` / IDE rules referencing `.agents/AGENTS.md`) so Codex, Claude Code, Cursor, and Antigravity load identical standards automatically.

---

## 4. Pillar 2 — Lightweight Read-Only "Integrena Catalog MCP"

Implement a clean, read-only **Integrena Catalog MCP Server** (invokable locally via `uv run python -m ...` over `stdio` or HTTP SSE for IDE/agent clients) backed directly by `integrena-core` introspection, PostgreSQL, and Polaris REST.

### 4.1 MCP Tool Surface

| Tool Name | Purpose for AI Design & Implementation | Backing Source |
| :--- | :--- | :--- |
| `list_canonical_entities` | Lists all canonical domain entities, fields, business keys, SCD-2 attributes, and foreign/crosswalk relationships. | `solutions/energy/canonical` introspection |
| `get_entity_relationship_graph` | Returns multi-hop relationship edges (`feeder → transformer → service_point → meter → consumer → orders`) and `global_entity_map` bindings. | `solutions/energy/canonical` + PostgreSQL |
| `list_connections_and_entities` | Lists configured source/target connections and their discovered external objects/schemas, field types, and sync modes. | `connections` & discovered entity metadata in PostgreSQL |
| `get_lakehouse_table_schema` | Inspects live Silver / Quarantine / Gold Iceberg table schemas, column types, and partition specs. | Polaris / Iceberg REST catalog (`platform/olap` & `energy_connectors.sinks`) |
| `list_pii_classifications` | Returns per-entity field classification (`PII.Sensitive`, `Operational`, `Public`), masking behavior, and required `authz` capability (e.g., `PII_VIEWER`). | Shared canonical + API PII metadata registry |
| `list_registered_workflows` | Discovers all `@workflow_tier`, `@stream_trigger`, and `@activity_tier` components, required activities, queues, and configured egress rate limits (`max_rps`). | `WorkflowCatalog` + `connectors-manifest.json` |
| `trace_record_impact_and_lineage` | Queries sample `strace` + `delivery_ledger` + `global_entity_map` impact paths for debugging or designing new downstream flows. | PostgreSQL read-only views (`strace`, `energy_store`) |

### 4.2 Design Principles for the MCP Server

* **Strictly Read-Only:** Coding agents can inspect schemas, sample lineage shapes (with PII masked by default unless authorized), and existing workflows cleanly with zero mutation risk.
* **Single Source of Truth:** Metadata comes dynamically from live Python `@dataclass` / `SQLAlchemy` / `WorkflowCatalog` definitions, PostgreSQL, and Polaris — guaranteed zero drift from running code.
* **PII-Safe Output:** Customer names, emails, phones, and street addresses in sample diagnostic responses honor the Data Explorer masking rules cleanly.

---

## 5. Pillar 3 — Automated AI Governance & Quality Gates

Combine metadata visibility with deterministic automated enforcement so AI-generated workflows and activities are verified before commit or merge:

1. **Strict Module Boundary Enforcement (`tach.toml`):**
   - Guarantees workflows in `solutions/<domain>/workflows/` remain sandbox-pure and free of DB, Kafka, or connector SDK imports.
   - Prevents cross-domain coupling and enforces strict 2-layer hexagonal port-adapter isolation across `platform/`, `solutions/`, and `apps/`.
2. **Temporal Determinism & Cloud-Agnostic Security (`.semgrep/integrena-rules.yml`):**
   - Catches forbidden wall-clock (`datetime.now()`, `time.time()`), `uuid.uuid4()`, `random.*` inside `**/workflows/**`, bare stdlib `logging`, unsafe XML/YAML/pickle, `boto3`/vendor SDK imports, and `shell=True`.
3. **Static Type Safety & Quality (`mypy`, `ruff`):**
   - Strict `mypy` checking with zero `Any` and zero `# type: ignore`.
   - Consistent structured `structlog` telemetry.
4. **Golden History Replay Certification (`simulators.replay_gate.cli`):**
   - Automatically enforces `--require-all-workflows` so every newly added or modified Temporal workflow has a verified non-determinism-free replay history fixture in `simulators/fixtures/temporal_histories/`.
5. **PII & Capability Governance Metadata:**
   - Centralize PII field classifications in a single typed metadata table on canonical entity specifications so API endpoints, Data Explorer masking, audit logs, and MCP `list_pii_classifications` share one authoritative definition.

---

## 6. Pillar 4 — Operational Graph Views & Enterprise Catalog Interoperability

1. **PostgreSQL Operational Knowledge Graph Views (`energy_store` + `strace`):**
   - Provide parameterized recursive CTE / join queries over `grid_topology`, `global_entity_map`, `meter_assets`, `consumers`, `work_orders`, and `strace` for blast-radius analysis (e.g., feeder outage impact on sensitive customers and open field work) and downstream dependency inspection.
2. **OpenLineage Emission (Optional Integration Hook):**
   - Emit standard **OpenLineage** run, job, and dataset events at extraction/sync completion from Temporal lifecycle hooks or activities so enterprise utility governance platforms stay synchronized with every pipeline execution.
3. **External OpenMetadata / DataHub MCP Interoperability:**
   - For enterprise utility deployments operating an external OpenMetadata or DataHub instance, configure the developer IDE's MCP client to connect **both** the **Integrena Catalog MCP** (cell internals) **and** the utility's **OpenMetadata MCP** (external ERP/warehouse governance, corporate glossary, and steward ownership).

---

## 7. Phased Delivery Roadmap (Future Execution)

| Phase | Deliverables | Primary Packages / Locations |
| :--- | :--- | :--- |
| **Phase 1: AI Playbooks & PII Spec Consolidation** | Author `.agents/skills/solution-engineer/SKILL.md`, cross-tool root pointers (`CLAUDE.md` / `AGENTS.md`), and unify canonical PII field tags into a shared spec. | `.agents/`, `solutions/energy/canonical/` |
| **Phase 2: Read-Only Integrena Catalog MCP** | Implement read-only MCP server exposing canonical entities, discovered connection schemas, Polaris/Iceberg tables, PII tags, and `WorkflowCatalog` metadata + unit/integration tests. | New MCP module/entrypoint + `apps/api` / `apps/worker` shared introspection |
| **Phase 3: Operational Blast-Radius & IDE Hooks** | Add SQL impact/lineage views over `grid_topology` + `global_entity_map` + `strace` and optional local git/IDE pre-check scripts running `ruff`, `mypy`, `tach`, `semgrep`, and `replay_gate`. | `solutions/energy/store/`, `platform/strace/`, `scripts/` |
| **Phase 4: Enterprise OpenLineage & External Catalog Bridge** | Implement optional `OpenLineageEmitter` adapter on workflow/batch completion plus documentation for pairing external OpenMetadata MCP servers in enterprise cells. | `platform/observability/` or `solutions/energy/connectors/`, `docs/` |
