# 01 — Repository Topology, Package Boundaries & Release Governance

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Architectural Pattern:** `2 + N` Repository Model (`integrena-core` App Monorepo + `integrena-infra` Cloud-Agnostic K8s/Helm & IaC Repo + 1 Thin Delivery Repo per Utility + 1 Reference Sandbox)

---

## 1. Why `2 + N` Repositories Is the Energy Gold Standard

| Model | Verdict | Why |
| :--- | :--- | :--- |
| **Single Monorepo (Core + Infra + All Utilities)** | **Rejected** | Legal/NERC CIP risk (Utility A's custom SAP Z-table code and sample payloads sit beside Utility B's); impossible to grant Utility A direct Git access or clean BYOC IaC audit. |
| **15 Core Micro-Repos** | **Rejected** | Cross-package refactoring across canonical models, Polars engine, connectors, platform libraries, and Ops UI turns into painful lockstep version PRs. |
| **`2 + N` (`integrena-core` + `integrena-infra` + `utility-<name>`)** | **Selected (Gold Standard)** | Atomic velocity inside Core App IP + dedicated Cloud Security ownership of `integrena-infra` (clean BYOC & On-Prem audits) + hard security/legal/release isolation per utility. |

---

## 2. Repo 1: `integrena-core` (Core Product Monorepo — Zero Cloud/IaC Lock-In)

Owned by Core Application Engineering. Publishes versioned SemVer Python wheels (Private PyPI / OCI registry) and signed container images (`integrena-runtime` base worker image, `api`, `integrena-web`). **Contains zero cloud-vendor SDKs, zero cloud IaC, and zero live customer infra.** *(For `integrena-infra`, see [11_cloud_agnostic_and_onprem_deployment_architecture.md](./11_cloud_agnostic_and_onprem_deployment_architecture.md).)*

Directory names, distribution names in `pyproject.toml`, and Python import namespaces follow a **strict 2-layer capability architecture** (`platform/` + `solutions/`) with zero `packages/` middle layer and no redundant `integrena-` / `integrena_` prefix:
* **Layer 1 (`platform/*`)**: 100% industry-agnostic single-capability packages (`seedwork`, `config`, `observability`, `secret_store`, `security`, `authz`, `database`, `pubsub`, `temporal`, `strace`, `replay`, `notification`, `audit`, `connections`, `delivery_ledger`, `entity_map`, `webhooks`, `storage`, `sftp`, `http_client`, `olap`), with `@integrena/ui` under `core/ui` so Python platform packages stay 100% Python.
* **Layer 2 (`solutions/energy/*`)**: All Energy vertical packages (`energy_canonical`, `energy_store`, `energy_ami`, `energy_connectors`, `energy_workflows`).

```text
integrena-core/
├── platform/                        # LAYER 1: 100% Industry-Agnostic Single-Capability Libraries
│   ├── seedwork/                    # Distribution: seedwork — 100% Pure Stdlib Kernel (Result, DomainError, AggregateRoot, prefix IDs)
│   ├── config/                      # Distribution: config (CellSettings)
│   ├── observability/               # Distribution: observability (OTel traces/metrics + structlog)
│   ├── secret_store/                # Distribution: secret-store (SecretProviderPort + K8s ..data tmpfs)
│   ├── security/                    # Distribution: security (AES-GCM cipher, SSRF policy, HMAC-SHA256, scrubber)
│   ├── authz/                       # Distribution: authz (4-Layer Local PDP, OIDC JWKS, L1 cache)
│   ├── database/                    # Distribution: database (SQLAlchemy async UoW, session runners, COPY bulk ingestor)
│   ├── pubsub/                      # Distribution: pubsub (Broker-agnostic ports, registry, kafka://, memory://)
│   ├── temporal/                    # Distribution: temporal (Temporal runtime, worker factory, 2 MB guard, Replayer)
│   ├── strace/                      # Distribution: strace (Trace lineage, multi-stage specs, retention)
│   ├── replay/                      # Distribution: replay (Audited 4-stage replay coordinator & repo)
│   ├── notification/                # Distribution: notification (3-stage notification engine & Temporal dispatch)
│   ├── audit/                       # Distribution: audit (Immutable operator audit_log & raw_event_audit)
│   ├── connections/                 # Distribution: connections (External endpoints, sync configs, sync runs, OAuth2 token store, PipelineGraphSpec)
│   ├── delivery_ledger/             # Distribution: delivery-ledger (Two-phase crash-safe idempotent outbound delivery ledger & executor)
│   ├── entity_map/                  # Distribution: entity-map (Global Entity Map canonical<->external crosswalk)
│   ├── webhooks/                    # Distribution: webhooks (Unified inbound webhook registry, routes & discriminator resolution)
│   ├── storage/                     # Distribution: storage (Pure ObjectStoragePort, PyArrow StorageCodec, ClaimCheckRouter, storage.adapters obstore/POSIX)
│   ├── sftp/                        # Distribution: sftp (Hardened SftpTransferPort & atomic temp+rename SftpOutboundClient)
│   ├── http_client/                 # Distribution: http-client (IP-pinned SSRF ResilientHttpClient, OAuth2/mTLS/circuit breaker & XXE-safe SoapMtlsClient)
│   └── olap/                        # Distribution: olap (OlapClientPort & ClickHouse HTTP ArrowStream adapter)
│
├── core/ui/                         # @integrena/ui — React 19 + Radix UI + Tailwind v4 primitives
│
├── solutions/                       # LAYER 2: Vertical Solution Packages (Strict 1-Way Dependency on platform/*)
│   └── energy/                      # Energy Utility Vertical Solution
│       ├── canonical/               # Distribution: energy-canonical (import: energy_canonical) — 100% pure IEC 62056/61968 models & rules
│       ├── store/                   # Distribution: energy-store (import: energy_store) — Energy SQLAlchemy ORM models & PG16 repositories
│       ├── ami/                     # Distribution: energy-ami (import: energy_ami) — 100% source-/sink-agnostic Polars + PyArrow Pre-VEE engine
│       ├── connectors/              # Distribution: energy-connectors (import: energy_connectors) — HES parsers, Silver sinks, discovery, enterprise adapters
│       └── workflows/               # Distribution: energy-workflows (import: energy_workflows) — Worker-only Temporal workflows, contracts, activities & ingestors
│
├── apps/
│   ├── api/                         # Pure HTTP FastAPI Operations Cockpit API (Composition Root — zero workflows/pubsub/sftp)
│   ├── worker/                      # Dedicated Temporal workload-tier workers & generic Pub/Sub stream bridge runner
│   └── web/                         # React 19 + TS + TanStack + Tailwind v4 Cockpit UI (core/services/web)
├── migrations/                      # Repo-root Utility Cell Alembic Composition Root
├── scripts/
│   └── check_coverage.py            # Per-package branch+statement coverage gate (>=90% domain, >=80% all others)
├── simulators/                      # Landis/Itron/ZONOS/Siemens/CIS/GIS/EAM/MDM/SAP/OMS simulators & 500K outage burst bench
├── docker/
│   ├── Dockerfile.runtime           # Base Python 3.13 OCI image for utility workers & migrator
│   ├── Dockerfile.api               # Pre-built pure HTTP Energy Ops API image (excludes workflows/worker/pubsub/sftp/simulators)
│   ├── Dockerfile.web               # Pre-built Nginx/Static Energy Ops UI image
│   └── docker-compose.local.yml     # Postgres 16 + Temporal + Redpanda + RustFS + Polaris + ClickHouse + OpenObserve
├── pyproject.toml                   # uv workspace root (29 Python members) + ruff + mypy --strict + pytest
├── pnpm-workspace.yaml              # pnpm workspace for core/services/web + core/ui
└── tach.toml                        # Strict acyclic 2-layer import-boundary enforcement across all Python packages
```

---

## 3. Package Dependency DAG (Enforced by `tach check`)

```mermaid
flowchart TD
    SEED["platform/seedwork<br/>(seedwork — 100% Pure Stdlib Kernel)"]
    PLAT["platform/{config,observability,secret_store,security,authz,<br/>database,pubsub,temporal,strace,replay,notification,<br/>audit,connections,delivery_ledger,entity_map,webhooks,<br/>storage,sftp,http_client,olap}"]
    CAN["solutions/energy/canonical<br/>(energy_canonical — 100% Pure Energy Domain)"]
    EST["solutions/energy/store<br/>(energy_store — Energy ORM Models & PG16 Repositories)"]
    AMI["solutions/energy/ami<br/>(energy_ami — Pure Polars + PyArrow Engine)"]
    CONN["solutions/energy/connectors<br/>(energy_connectors — HES Parsers, Sinks, Enterprise Adapters)"]
    WFL["solutions/energy/workflows<br/>(energy_workflows — Worker-Only Temporal Workflows & Activities)"]
    API["apps/api<br/>(api — Pure HTTP FastAPI Composition Root)"]
    WRK["apps/worker<br/>(worker — Temporal Workers & Stream Bridge)"]
    CUST["utility-<customer><br/>(Plain Python Temporal Flows & Mappers)"]

    PLAT --> SEED
    CAN --> SEED
    EST --> CAN
    EST --> PLAT
    AMI --> CAN
    AMI --> PLAT
    CONN --> CAN
    CONN --> AMI
    CONN --> PLAT
    WFL --> CAN
    WFL --> AMI
    WFL --> CONN
    WFL --> PLAT
    API --> CAN
    API --> EST
    API --> AMI
    API --> CONN
    API --> PLAT
    WRK --> CAN
    WRK --> EST
    WRK --> AMI
    WRK --> CONN
    WRK --> WFL
    WRK --> PLAT
    CUST --> CAN
    CUST --> AMI
    CUST --> CONN
    CUST --> WFL
    CUST --> PLAT
```

**Non-Negotiable Architectural Rules (CI-Enforced via `tach check` & AST Guards):**
1. **Strict 2-Layer Boundary (`platform/` vs `solutions/`):** `platform/*` owns single, cohesive, **100% industry-agnostic** capabilities with zero circular dependencies and zero imports of `solutions/*`, `apps/*`, or `simulators`. The legacy `packages/` directory does not exist.
2. **`solutions/energy/canonical` (`energy_canonical`)** MUST have **zero** third-party framework, ORM, HTTP, Kafka, Temporal, or cloud SDK imports (stdlib + `seedwork` only).
3. **`solutions/energy/ami` (`energy_ami`)** MUST remain **100% source- and sink-agnostic** — zero `storage.adapters`, `obstore`, `pyiceberg`, `duckdb`, `lxml`, `httpx`, `http_client`, `sftp`, `energy_connectors`, `sqlalchemy`, `fastapi`, or `temporal` imports. It depends exclusively on `seedwork`, `storage.ports`, `storage.codecs`, `energy_canonical`, `polars`, `pyarrow`, and `structlog`.
4. **`solutions/energy/connectors` (`energy_connectors`)** implements Energy HES parsers, discovery, enterprise adapters, and Silver sinks using `platform/{http_client,storage,delivery_ledger,connections}` (with `platform/olap` structurally satisfying `ArrowStreamTransportPort` at the Composition Root) — it MUST NOT import SQLAlchemy, FastAPI, Temporal, `pubsub`, or `sftp`.
5. **`solutions/energy/workflows` (`energy_workflows`)** is **Worker-only** (strictly forbidden in `apps/api` and `docker/Dockerfile.api`). Inside `energy_workflows`, `workflows/` MUST remain 100% deterministic (`tach`-enforced: zero imports of `database`, `energy_connectors`, `pubsub`, or `energy_ami`).
6. Strict typing & observability across every package: `mypy --strict`, zero `# type: ignore`, zero `typing.Any`, zero `# noqa`, zero stdlib `logging` (`structlog` + OTel only).

---

## 4. Repos 2..N: `utility-<customer>` (Thin Single-Tenant Utility Repo)

Every utility customer gets an independent, auditable repository that contains **zero core engine code** — only that utility's business workflows, custom mappings, environment configs, and deployment stack.

```text
utility-acme-power/
├── src/utility_acme/
│   ├── flows/                       # Plain Python Temporal Workflows (Git-diffable, tested)
│   │   ├── mdm_hes_extract.py       #   Multi-HES scatter-gather (streaming or consolidated)
│   │   ├── ami_batch_ingest.py      #   Bronze SFTP/S3 drop -> Polars Silver -> MDM Kafka
│   │   ├── outage_storm.py          #   Last-Gasp -> OMS alert + durable 4h escalation
│   │   └── sap_isu_billing.py       #   Validated reads & master data -> SAP IS-U
│   ├── mappers/                     # Utility-specific SAP Z-tables & business rules
│   │   └── sap_isu_z_mappings.py
│   └── workers/                     # Physically isolated bulkhead entrypoints
│       ├── storm_outage_worker.py   #   Kafka micro-batch + Queue: storm-escalations (low latency, <5s SLA)
│       ├── ami_bulk_worker.py       #   Queue: ami-bulk (high RAM Polars/Arrow)
│       └── command_worker.py        #   Queues: commands-erp, hes-landis_gyr, hes-itron
├── config/                          # Non-secret declarative config per environment
│   ├── dev.yaml                     #   Endpoints, Kafka topics, HES concurrency caps, SLAs
│   ├── qa.yaml
│   ├── uat.yaml
│   └── prod.yaml                    #   Secrets NEVER stored here (K8s External Secrets / Vault refs)
├── deploy/                          # Customer's live deployment (AWS / Azure / GCP / On-Prem K8s)
│   ├── helm/                        #   Helm values overriding integrena-infra/charts/integrena-cell==1.4.2
│   │   ├── values-dev.yaml
│   │   ├── values-qa.yaml
│   │   └── values-prod.yaml
│   └── infra/                       #   Thin provider bootstrap (aws / azure / onprem) pinning integrena-infra==1.4.2
├── tests/
│   ├── unit/                        # Pure mapper & Temporal time-skipping flow tests
│   └── fixtures/                    # Sanitized sample CMEP / MultiSpeak XML files
├── Dockerfile                       # FROM registry/integrena-runtime:1.4.2 + COPY src/
├── pyproject.toml                   # Pins integrena-* == 1.4.2
└── .github/workflows/
    ├── ci.yml                       # ruff + mypy + pytest + Temporal time-skipping tests
    ├── provision-infra.yml          # Stateful cell-infra stack (approval gated for prod)
    └── deploy-apps.yml              # Stateless cell-apps stack (Dev -> QA -> UAT -> Prod)
```

---

## 5. Reference Sandbox Repo (`utility-reference-sandbox`)

A dedicated internal repo structured **identically** to `utility-<customer>`, wired into `integrena-core` release CI:
* Tests every new `integrena-core` release candidate against mock Landis+Gyr, Itron, Siemens, Oracle MDM, and SAP IS-U simulators.
* Runs the 10M-interval Polars benchmark and 500K-event storm chaos test before a SemVer tag (`v1.x.y`) is published to the private PyPI / OCI artifact registry.
* Doubles as the **golden cookiecutter template** when onboarding a new utility customer (new customer cell spun up in <1 day).

---

## 6. Git Branching Model, Release Governance & Upgrade Lifecycle

### Standard Branching Strategy (All `2 + N` Repositories)
* **`development` (Default Branch):** Integration & Staging branch. Every `feat/*`, `fix/*`, and `chore/*` branch is created from `development` and merged back into `development` via Pull Request with passing CI gates. Merges to `development` deploy to **Staging**.
* **`main` (Production Branch):** Protected production branch. Promoted strictly via PR from `development` → `main`. Merges/tags on `main` publish SemVer releases and trigger **Production** deployments.
* **Branch Protection:** Both `development` and `main` require Pull Requests + passing CI status checks (no direct pushes).

### Release Cadence
1. **Core Release (`integrena-core`):**
   * Merge to `main` → CI runs `ruff`, `mypy --strict`, `tach check`, Semgrep, unit + Postgres Narrow Integration tests, `scripts/check_coverage.py`, `web` (`tsc`, `oxlint`, `vitest`), and `utility-reference-sandbox` E2E suite.
   * Tagging `v1.4.2` publishes:
     * Python wheels (`seedwork`, `config`, `observability`, `secret-store`, `security`, `authz`, `database`, `pubsub`, `temporal`, `strace`, `replay`, `notification`, `audit`, `connections`, `delivery-ledger`, `entity-map`, `webhooks`, `storage`, `sftp`, `http-client`, `olap`, `energy-canonical`, `energy-store`, `energy-ami`, `energy-connectors`, `energy-workflows`) to private PyPI / OCI registry.
     * Immutable Docker images (`integrena-runtime:1.4.2` base worker image, `integrena-api:1.4.2`, `integrena-web:1.4.2`) signed with Cosign + SBOM to private OCI registry (and offline air-gap bundle via `integrena-infra`).
2. **Utility Promotion & Safe Temporal Workflow Rollouts (`utility-<customer>`):**
   * Utility upgrades are explicit 1-line version bumps in `pyproject.toml` + `Dockerfile` reviewed via PR.
   * Promotes strictly through **`Dev → QA → UAT (Utility CAB Sign-Off) → Prod`**.
   * **Temporal Non-Determinism Protection (Mandatory):** Because multi-hour MDM extraction workflows may be mid-flight during deployments, any workflow logic change MUST use `workflow.patched("patch-id")` or Temporal **Worker Versioning (Build IDs)** — validated automatically by Temporal Replay Tests (`Replayer`) against exported production workflow histories in CI.
   * During summer storm peak or winter freeze moratoriums, a utility stays pinned on its certified version with optional security patch backports (`v1.4.3`).

---

## 7. Local Developer Stack (`docker-compose.local.yml`)

Every engineer runs a complete, self-contained Utility Cell locally in <30 seconds:
* **PostgreSQL 16** (Operational DB + Temporal persistence DB)
* **Temporal Server + Temporal Web UI** (`localhost:8233`)
* **Redpanda** (Kafka-compatible single-binary broker + Console on `localhost:8080`, zero JVM RAM bloat)
* **RustFS** (S3-compatible Bronze/Silver/Quarantine buckets)
* **Apache Polaris** (Iceberg REST Catalog) + **ClickHouse** (optional hot support/serving profile)
* **SFTPGo** (cloud-agnostic local SFTP → RustFS ingress)
* **OpenTelemetry Collector + OpenObserve** (`localhost:5080`, OTLP gRPC `:4317` / HTTP `:4318`)
* **HES/MDM Simulators** (Landis REST/CMEP, Itron SOAP, Siemens EnergyIP, Mock SAP IS-U)
