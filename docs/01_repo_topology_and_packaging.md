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

Directory names, distribution names in `pyproject.toml`, and Python import namespaces under `packages/`, `platform/`, `solutions/`, and `apps/` omit the redundant `integrena-` / `integrena_` prefix (using clean capability names like `canonical`, `pubsub`, `secret_store`, `energy`).

```text
integrena-core/
├── packages/                        # Domain, Engine, Connectors & UI Libraries
│   ├── canonical/                   # Distribution: canonical (import: canonical)
│   │   ├── src/canonical/ #   100% pure IEC 62056-61 OBIS + IEC 61968-9 CIM models,
│   │   └── tests/unit/              #   Result[T, E], prefix IDs (ig_*), zero third-party deps
│   ├── ami/                         # Distribution: ami (import: ami)
│   │   ├── src/ami/       #   100% source- & sink-agnostic Polars + PyArrow Pre-VEE engine:
│   │   │   ├── ports/               #   ObjectStoragePort, AmiVendorParserPort, SilverReadingsSinkPort
│   │   │   ├── schemas/             #   Arrow RAW/SILVER/QUARANTINE schemas & Parquet/IPC bomb guards
│   │   │   ├── vee/                 #   DST 23h/25h normalizer, exact Decimal rollover, storm clusterer
│   │   │   ├── pipeline/            #   ProcessBronzeBatch & Surgical ReprocessQuarantine coordinators
│   │   │   ├── codecs.py            #   Native PyArrow C++ streaming GZIP/ZSTD codecs (zero zstandard)
│   │   │   ├── coalescer.py         #   Lock-free-flush MicroBatchCoalescer
│   │   │   └── registry.py          #   Pure vendor-agnostic VendorParserRegistry
│   │   └── tests/unit/
│   ├── connectors/                  # Distribution: connectors (import: connectors)
│   │   ├── src/connectors/
│   │   │   ├── storage/             #   ObstoreObjectStorage (S3/MinIO/ADLS/GCS) & FileSystemObjectStorage
│   │   │   ├── parsers/             #   Streaming ZONOS, Landis+Gyr, Itron, Siemens & Canonical Generic parsers
│   │   │   ├── sinks/               #   Parquet, PyIceberg REST, ClickHouse ArrowStream, Composite & DuckDB
│   │   │   ├── olap/                #   ClickHouse HTTP ArrowStream transport adapter
│   │   │   ├── transports/          #   http_rest, soap_mtls, sftp_outbound, claim_check
│   │   │   ├── hes/                 #   Outbound HES adapters (landis_gyr, itron, zonos, siemens, sensus)
│   │   │   ├── enterprise/          #   oracle_mdm, sap_isu, itron_ee, oms_generic
│   │   │   └── ledger/              #   TwoPhaseDeliveryExecutor
│   │   └── tests/unit/
│   └── ui/                          # @integrena/ui — React 19 + Radix UI + Tailwind v4 primitives
│
├── platform/                        # 100% Domain-Agnostic Single-Capability Infrastructure Libraries
│   ├── config/                      # Distribution: config (CellSettings)
│   ├── observability/               # Distribution: observability (OTel traces/metrics + structlog)
│   ├── secret_store/                # Distribution: secret-store (SecretProviderPort + K8s ..data tmpfs)
│   ├── security/                    # Distribution: security (SSRF policy, HMAC-SHA256, O(N) scrubber)
│   ├── database/                    # Distribution: database (SQLAlchemy async UoW, PG16 repos, Alembic V1)
│   ├── pubsub/                      # Distribution: pubsub (Broker-agnostic ports, registry, kafka://, memory://)
│   ├── temporal/                    # Distribution: temporal (Temporal runtime, worker factory, 2 MB guard, Replayer)
│   ├── strace/                      # Distribution: strace (Trace lineage, multi-stage specs, retention)
│   └── replay/                      # Distribution: replay (Audited replay coordinator & repo)
│
├── solutions/                       # Reusable Vertical Solution Accelerators (Composes platform/* + packages/*)
│   └── energy/                      # Distribution: energy (import: energy)
│       ├── src/energy/
│       │   ├── contracts/           #   UtilityTopic, UtilityTaskQueue, workflow/activity DTOs, PipelineGraphSpec
│       │   ├── workflows/           #   100% deterministic Temporal workflows (MdmHesExtract, HesVendorExtractChild, OutageEscalationSweep, ServiceOrderSync, WorkOrderSync, MeterAssetSync)
│       │   ├── activities/          #   DI-injected activities + 3-tier Bronze/Slice correlation resolver
│       │   ├── storm_worker/        #   Hot-path micro-batch outage consumer (zero per-meter Temporal starts)
│       │   └── workers/             #   Physically isolated bulkhead worker pool builders (per-HES rate limits)
│       └── tests/{unit,integration}/#   Pure unit tests + Temporal time-skipping/Replayer integration tests
│
├── apps/
│   ├── api/                         # Pure HTTP FastAPI Energy Operations Cockpit API (Composition Root)
│   │   ├── src/api/       #   OIDC JWKS + Hierarchical Local PDP, Lineage, Slice Tracker, Replay
│   │   └── tests/
│   └── web/                         # React 19 + TS + TanStack + Tailwind v4 Cockpit UI
│       ├── src/
│       └── package.json             #   pnpm + oxlint + tsc + vitest
├── scripts/
│   └── check_coverage.py            # Per-package branch+statement coverage gate (>=90% domain, >=80% all others)
├── simulators/                      # Landis/Itron/ZONOS/Siemens/MDM mock servers + 10M-row bench
├── docker/
│   ├── Dockerfile.runtime           # Base Python 3.13 OCI image for utility workers (installs all core wheels)
│   ├── Dockerfile.api               # Pre-built Energy Ops API image
│   ├── Dockerfile.web               # Pre-built Nginx/Static Energy Ops UI image
│   └── docker-compose.local.yml     # Postgres 16 + Temporal + Redpanda + MinIO + Polaris + ClickHouse + LGTM
├── pyproject.toml                   # uv workspace root + ruff + mypy --strict + pytest
├── pnpm-workspace.yaml              # pnpm workspace for apps/web + packages/ui
└── tach.toml                        # Strict acyclic import-boundary enforcement across all 14 Python packages
```

---

## 3. Package Dependency DAG (Enforced by `tach check`)

```mermaid
flowchart TD
    SEED["platform/seedwork<br/>(seedwork — 100% Pure Stdlib Kernel)"]
    CAN["packages/canonical<br/>(canonical — 100% Pure Domain)"]
    CFG["platform/config<br/>(config)"]
    OBS["platform/observability<br/>(observability)"]
    SEC["platform/secret_store<br/>(secret-store)"]
    SECU["platform/security<br/>(security)"]
    DB["platform/database<br/>(database — 100% Pure SQLAlchemy Engine, Base & UoW)"]
    EST["packages/energy_store<br/>(energy-store — Energy ORM Models & PG16 Repositories)"]
    PUB["platform/pubsub<br/>(pubsub — librdkafka + memory)"]
    TMP["platform/temporal<br/>(temporal — Runtime, Registry & Replayer)"]
    STR["platform/strace<br/>(strace)"]
    REP["platform/replay<br/>(replay)"]
    AMI["packages/ami<br/>(ami — Pure Polars + PyArrow Engine)"]
    CONN["packages/connectors<br/>(connectors — obstore, PyIceberg, DuckDB, lxml, httpx)"]
    ENG["solutions/energy<br/>(energy — Reusable Energy Workflows, Activities & Tier Pools)"]
    API["apps/api<br/>(api — Composition Root, FastAPI)"]
    CUST["utility-<customer><br/>(Plain Python Temporal Flows & Mappers)"]

    CAN --> SEED
    SEC --> SEED
    SECU --> SEED
    PUB --> SEED
    PUB --> SECU
    TMP --> SEED
    TMP --> SECU
    STR --> SEED
    STR --> DB
    REP --> SEED
    REP --> DB
    EST --> CAN
    EST --> DB
    EST --> SECU
    AMI --> CAN
    CONN --> CAN
    CONN --> AMI
    CONN --> SEC
    CONN --> SECU
    ENG --> CAN
    ENG --> EST
    ENG --> AMI
    ENG --> CONN
    ENG --> PUB
    ENG --> TMP
    API --> CAN
    API --> EST
    API --> AMI
    API --> CONN
    API --> CFG
    API --> OBS
    API --> SEC
    API --> SECU
    API --> DB
    API --> STR
    API --> REP
    CUST --> CAN
    CUST --> AMI
    CUST --> CONN
    CUST --> ENG
    CUST --> DB
```

**Non-Negotiable Architectural Rules (CI-Enforced via `tach check` & AST Guards):**
1. **`packages/canonical`** MUST have **zero** third-party framework, ORM, HTTP, Kafka, Temporal, or cloud SDK imports.
2. **`packages/ami`** MUST remain **100% source- and sink-agnostic** — zero `obstore`, `pyiceberg`, `duckdb`, `lxml`, `httpx`, `zstandard`, `sqlalchemy`, `fastapi`, `temporal`, or vendor parser imports. It depends exclusively on `canonical`, `polars`, `pyarrow`, and `structlog`.
3. **`packages/connectors`** implements the hexagonal ports declared in `packages/ami` and `platform/secret_store` — it MUST NOT import SQLAlchemy, FastAPI, or Temporal.
4. **`platform/*`** libraries own single, cohesive, **100% domain-agnostic** infrastructure capabilities with zero circular dependencies and zero references to domain adapters in `packages/connectors` or vertical workflows in `solutions/*`.
5. **`solutions/*`** packages (e.g., `solutions/energy`) compose `platform/*` and `packages/*` into reusable vertical blueprints imported by Solution Engineers in `utility-<customer>`. Inside `solutions/*`, `workflows/` MUST remain 100% deterministic (`tach`-enforced: zero imports of `database`, `connectors`, `pubsub`, or `ami`).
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
     * Python wheels (`canonical`, `ami`, `connectors`, `config`, `observability`, `secret-store`, `security`, `database`, `pubsub`, `temporal`, `strace`, `replay`, `energy`) to private PyPI / OCI registry.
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
* **MinIO** (S3-compatible Bronze/Silver/Quarantine buckets with native WORM Object Lock + Webhook/Kafka notifications)
* **Apache Polaris** (Iceberg REST Catalog) + **ClickHouse** (optional hot support/serving profile)
* **SFTPGo** (cloud-agnostic local SFTP → MinIO ingress)
* **OpenTelemetry Collector + Grafana LGTM** (`localhost:3001`)
* **HES/MDM Simulators** (Landis REST/CMEP, Itron SOAP, Siemens EnergyIP, Mock SAP IS-U)
