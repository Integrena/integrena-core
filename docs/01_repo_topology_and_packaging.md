# 01 — Repository Topology, Package Boundaries & Release Governance

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Architectural Pattern:** `2 + N` Repository Model (`integrena-core` App Monorepo + `integrena-infra` Cloud-Agnostic K8s/Helm & IaC Repo + 1 Thin Delivery Repo per Utility + 1 Reference Sandbox)

---

## 1. Why `2 + N` Repositories Is the Energy Gold Standard

| Model | Verdict | Why |
| :--- | :--- | :--- |
| **Single Monorepo (Core + Infra + All Utilities)** | **Rejected** | Legal/NERC CIP risk (Utility A's custom SAP Z-table code and sample payloads sit beside Utility B's); impossible to grant Utility A direct Git access or clean BYOC IaC audit. |
| **15 Core Micro-Repos** | **Rejected** | Cross-package refactoring across canonical models, Polars parsers, connectors, and Ops UI turns into painful lockstep version PRs. |
| **`2 + N` (`integrena-core` + `integrena-infra` + `utility-<name>`)** | **Selected (Gold Standard)** | Atomic velocity inside Core App IP + dedicated Cloud Security ownership of `integrena-infra` (clean BYOC & On-Prem audits) + hard security/legal/release isolation per utility. |

---

## 2. Repo 1: `integrena-core` (Core Product Monorepo — Zero Cloud/IaC Lock-In)

Owned by Core Application Engineering. Publishes versioned SemVer Python wheels (Private PyPI / OCI registry) and signed container images (`runtime`, `ops-api`, `ops-ui`). **Contains zero cloud-vendor IaC or live customer infra.** *(For `integrena-infra`, see [11_cloud_agnostic_and_onprem_deployment_architecture.md](./11_cloud_agnostic_and_onprem_deployment_architecture.md).)*

```text
integrena-core/
├── packages/
│   ├── integrena-canonical/         # Pure IEC 61968-9 / CIM domain models, Result[T, E],
│   │   ├── src/integrena_canonical/ #   ID prefixes, Value Objects, zero framework/ORM deps
│   │   └── tests/unit/
│   ├── integrena-ami/               # Bronze -> Silver Polars/PyArrow columnar engine,
│   │   ├── src/integrena_ami/       #   CMEP / MultiSpeak XML / ZONOS OBIS / EnergyIP parsers,
│   │   │   ├── parsers/             #   UTC/DST 23h-25h normalizer, Pre-VEE Quarantine,
│   │   │   ├── vee/                 #   Swappable SilverReadingsSinkPort (Iceberg / ClickHouse)
│   │   │   └── storage/             #   DuckDB read-only query adapter
│   │   └── tests/
│   ├── integrena-connectors/        # Hexagonal connector ports + concrete adapters
│   │   ├── src/integrena_connectors/
│   │   │   ├── ports/               #   HesConnectorPort, MdmEgressPort, ErpConnectorPort
│   │   │   ├── transports/          #   http_rest, soap_wssec_mtls, sftp, kafka, s3
│   │   │   ├── hes/                 #   landis_gyr, itron, siemens, zonos, sensus
│   │   │   └── enterprise/          #   oracle_mdm, sap_isu, itron_ee, oms
│   │   └── tests/
│   └── integrena-runtime/           # Temporal worker bootstrap, Postgres repositories,
│       ├── src/integrena_runtime/   #   Alembic migrations, Meter-to-HES Asset Directory,
│       │   ├── db/                  #   BatchManifest & DeliveryLedger SQLAlchemy mappers,
│       │   ├── temporal/            #   Kafka consumer/producer harness, OTel, Secrets
│       │   ├── kafka/
│       │   └── observability/
│       └── tests/
├── apps/
│   ├── ops-api/                     # FastAPI backend for Energy Operations Cockpit
│   │   ├── src/integrena_ops_api/   #   Entra ID OIDC + RBAC, Lineage, Slice Tracker, Replay
│   │   └── tests/
│   └── ops-ui/                      # React 19 + TS + TanStack + Tailwind v4 Cockpit UI
│       ├── src/
│       └── package.json             #   pnpm + oxlint + tsc + vitest
├── simulators/                      # Landis/Itron/ZONOS/Siemens/MDM mock servers + 10M-row bench
├── docker/
│   ├── Dockerfile.runtime           # Base Python + Polars + Arrow + Temporal runtime image
│   ├── Dockerfile.ops-api           # Pre-built Energy Ops API image
│   ├── Dockerfile.ops-ui            # Pre-built Nginx/Static Energy Ops UI image
│   └── docker-compose.local.yml     # Postgres 16 + Temporal + Redpanda + MinIO + Polaris + ClickHouse + LGTM
├── pyproject.toml                   # uv workspace root + ruff + mypy --strict
├── pnpm-workspace.yaml              # pnpm workspace for ops-ui
└── tach.toml                        # Strict import-boundary enforcement across packages
```

---

## 3. Package Dependency DAG (Enforced by `tach check`)

```mermaid
flowchart TD
    CAN["integrena-canonical<br/>(100% Pure Domain — Zero External Deps)"]
    AMI["integrena-ami<br/>(Polars, PyArrow, DuckDB, obstore, lxml)"]
    CONN["integrena-connectors<br/>(httpx, zeep, aiokafka, obstore, asyncssh)"]
    RT["integrena-runtime<br/>(Temporal SDK, SQLAlchemy, Alembic, OTel)"]
    API["apps/ops-api<br/>(FastAPI, OIDC/JWKS)"]
    CUST["utility-<customer><br/>(Plain Python Temporal Flows & Mappers)"]

    AMI --> CAN
    CONN --> CAN
    RT --> CAN
    RT --> AMI
    RT --> CONN
    API --> RT
    API --> CAN
    CUST --> RT
    CUST --> CONN
    CUST --> AMI
    CUST --> CAN
```

**Non-Negotiable Architectural Rules (CI-Enforced):**
1. `integrena-canonical` MUST have **zero** third-party framework, ORM, HTTP, Kafka, Temporal, or AWS imports.
2. `integrena-ami` MUST NOT import SQLAlchemy, FastAPI, or Temporal — it operates purely on streams, S3 URIs, and canonical DataFrames/DTOs so it can be benchmarked and tested standalone.
3. `integrena-connectors` MUST NOT import Temporal or SQLAlchemy — connectors are pure stateless transport/protocol adapters injected into Temporal Activities by `integrena-runtime`.
4. Strict typing across every package: `mypy --strict`, zero `# type: ignore`, zero `typing.Any`, zero stdlib `logging` (`structlog` + OTel only).

---

## 4. Repos 2..N: `utility-<customer>` (Thin Single-Tenant Utility Repo)

Every utility customer gets an independent, auditable repository that contains **zero core engine code** — only that utility's business workflows, custom mappings, environment configs, and deployment stack.

```text
utility-acme-power/
├── src/utility_acme/
│   ├── flows/                       # Plain Python Temporal Workflows (Git-diffable, tested)
│   │   ├── mdm_hes_extract.py       #   Multi-HES scatter-gather (streaming or consolidated)
│   │   ├── ami_batch_ingest.py      #   Bronze SFTP/S3 drop -> Silver Polars -> MDM Kafka
│   │   ├── outage_storm.py          #   Last-Gasp -> OMS alert + durable 4h escalation
│   │   └── sap_isu_billing.py       #   Validated reads & master data -> SAP IS-U
│   ├── mappers/                     # Utility-specific SAP Z-tables & business rules
│   │   └── sap_isu_z_mappings.py
│   └── workers/                     # Physically isolated bulkhead entrypoints
│       ├── storm_outage_worker.py   #   Queue: storm-outages (low latency, <5s SLA)
│       ├── ami_bulk_worker.py       #   Queue: ami-bulk (high RAM Polars/DuckDB)
│       └── command_worker.py        #   Queues: commands-erp, hes-landis, hes-itron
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
├── Dockerfile                       # FROM ecr/integrena-runtime:1.4.2 + COPY src/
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
   * Merge to `main` → CI runs `ruff`, `mypy --strict`, `tach check`, unit + Postgres Narrow Integration tests, `ops-ui` (`tsc`, `oxlint`, `vitest`), and `utility-reference-sandbox` E2E suite.
   * Tagging `v1.4.2` publishes:
     * Python wheels (`integrena-canonical`, `integrena-ami`, `integrena-connectors`, `integrena-runtime`) to private PyPI / OCI registry.
     * Immutable Docker images (`integrena-runtime:1.4.2`, `integrena-ops-api:1.4.2`, `integrena-ops-ui:1.4.2`) signed with Cosign + SBOM to private OCI registry (and offline air-gap bundle via `integrena-infra`).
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
