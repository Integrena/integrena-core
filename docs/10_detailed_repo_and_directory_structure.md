# 10 — Complete Repository & File-by-File Directory Structure Blueprint

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Companion Doc:** [01_repo_topology_and_packaging.md](./01_repo_topology_and_packaging.md)  
**Purpose:** Exact, build-ready directory and file layout for all repositories in the Integrena `2 + N` cloud-agnostic ecosystem so engineers and automation can scaffold every package with zero structural drift.

---

## 1. Repository Inventory (`2 + N` + Reference Sandbox)

| Repo Name | Count | Owner | Purpose & Publishing Artifacts |
| :--- | :--- | :--- | :--- |
| **`integrena-core`** | **1** | Core App Engineering | Reusable Energy Application IP: 4 Python packages (Private PyPI / OCI), `ops-api` + `ops-ui` + `runtime` signed images, simulators, and docs. **Zero cloud-vendor SDKs or IaC code.** |
| **`integrena-infra`** | **1** | Cloud & Platform Security | Universal Cloud-Agnostic **Kubernetes Helm Chart (`charts/integrena-cell`)**, thin provider bootstraps (`providers/{aws,azure,gcp,onprem}`), Air-Gap Offline Bundle toolkit, and internal `shared-services` registry. |
| **`utility-<customer>`** *(e.g. `utility-acme-power`)* | **N** *(1 per utility)* | Utility Delivery Team (+ optional utility engineers) | Single-tenant utility flows (plain Python Temporal workflows), custom SAP/MDM mappings, Helm values (`dev`/`qa`/`uat`/`prod`), and thin provider infra pinning `integrena-infra==1.x.y`. |
| **`utility-reference-sandbox`** | **1** | Core Platform Engineering (CI) | Golden cookiecutter template & E2E/10M-meter release-certification repo matching `utility-<customer>` 1:1. |

---

## 2. Repo 1: `integrena-core` — Complete Directory Tree

```text
integrena-core/
├── .agents/
│   ├── AGENTS.md                                    # Architectural laws (Hexagonal, typing, TDD, OTel)
│   └── skills/                                      # Role playbooks (architect, backend, frontend, infra, qa)
├── .github/
│   └── workflows/
│       ├── ci-python.yml                            # uv + ruff + mypy --strict + tach check + pytest
│       ├── ci-frontend.yml                          # pnpm + tsc + oxlint + vitest + build
│       └── release.yml                              # SemVer tag -> Private PyPI wheels + Cosign-signed OCI images
├── docs/                                            # Living Architecture Specifications (00..11)
│   ├── 00_master_architecture_plan.md
│   ├── 01_repo_topology_and_packaging.md
│   ├── 02_canonical_domain_and_medallion_data_architecture.md
│   ├── 03_ami_columnar_engine_and_vee_quarantine.md
│   ├── 04_temporal_orchestration_and_kafka_bulkheads.md
│   ├── 05_connectors_and_utility_protocols.md
│   ├── 06_energy_operations_cockpit_and_api.md
│   ├── 07_infrastructure_security_and_utility_cells.md
│   ├── 08_testing_simulation_and_scale_verification.md
│   ├── 09_transactional_sync_support_and_reuse_map.md
│   ├── 10_detailed_repo_and_directory_structure.md
│   └── 11_cloud_agnostic_and_onprem_deployment_architecture.md
│
├── packages/
│   ├── integrena-canonical/                         # LAYER 0: 100% Pure Domain (ZERO external deps)
│   │   ├── pyproject.toml
│   │   ├── src/integrena_canonical/
│   │   │   ├── __init__.py
│   │   │   ├── result.py                            # Result[T, E] + typed DomainError base
│   │   │   ├── ids.py                               # Prefix IDs (ig_mtr_, ig_bat_, ig_job_, ig_slc_, ig_dlv_, ig_out_)
│   │   │   ├── enums.py                             # HesVendor (incl. ZONOS), ProfileType, ReadingKind, QualityFlag, QuarantineReasonCode
│   │   │   ├── obis.py                              # IEC 62056-61 DLMS/COSEM OBIS parser & registry (tariff_tier 0..8)
│   │   │   ├── models/
│   │   │   │   ├── meter_asset.py                   # SCD Type-2 MeterAsset + Grid Topology (transformer_id, feeder_id)
│   │   │   │   ├── meter_reading.py                 # CanonicalMeterReading (capturedAt vs measuredAt, revision, statusWord)
│   │   │   │   ├── batch_manifest.py                # BatchManifest + Zero-Loss Reconciliation invariant
│   │   │   │   ├── extraction.py                    # MdmExtractCommand, ExtractionJob, ExtractionSlice
│   │   │   │   ├── outage.py                        # OutageEvent, OutageRecord, FeederOutageGroup
│   │   │   │   ├── transactional.py                 # ServiceOrder, WorkOrder, CrosswalkLink
│   │   │   │   └── pipeline_graph.py                # Static PipelineGraphSpec for live UI visualization
│   │   │   └── events/
│   │   │       └── domain_events.py                 # Pure frozen dataclass domain events
│   │   └── tests/unit/                              # Zero-mock pure domain & OBIS unit tests
│   │
│   ├── integrena-ami/                               # LAYER 1A: High-Volume Columnar Engine (Polars + PyArrow + DuckDB)
│   │   ├── pyproject.toml
│   │   ├── src/integrena_ami/
│   │   │   ├── ports/
│   │   │   │   ├── parser_port.py                   # AmiVendorParserPort + BatchIngestContext
│   │   │   │   ├── silver_storage_port.py           # SilverReadingsSinkPort & SilverReadingsQueryPort
│   │   │   │   ├── object_storage_port.py           # ObjectStoragePort (obstore: S3 / MinIO / ADLS / GCS + Byte-Range GET)
│   │   │   │   └── asset_snapshot_port.py           # S3 SCD-2 MeterAsset snapshot reader
│   │   │   ├── parsers/
│   │   │   │   ├── landis_cmep_parser.py            # Streaming Polars CMEP/CSV parser
│   │   │   │   ├── itron_multispeak_parser.py       # Streaming lxml.iterparse MultiSpeak/CIM XML parser
│   │   │   │   ├── zonos_obis_parser.py             # Streaming ijson/Polars ZONOS DBRead OBIS JSON parser
│   │   │   │   ├── siemens_energyip_parser.py       # Streaming EnergyIP XML/NDJSON parser
│   │   │   │   └── registry.py                      # Vendor -> Parser lookup
│   │   │   ├── vee/
│   │   │   │   ├── dst_normalizer.py                # UTC + Meter IANA TZ + DST 23h/25h disambiguation
│   │   │   │   ├── unit_and_rollover.py             # Wh->kWh, CT/PT multiplier, Solar DER, 5/6-digit rollover
│   │   │   │   ├── revision_dedup.py                # Cross-batch revision & quality precedence deduplicator
│   │   │   │   └── quarantine_engine.py             # Vectorized Valid vs Quarantine split + zero-loss proof
│   │   │   ├── storage/
│   │   │   │   ├── s3_object_storage.py             # S3 Bronze WORM + Byte-Range raw snippet reader
│   │   │   │   ├── iceberg_silver_adapter.py        # Default ACID Apache Iceberg REST (Polaris/Lakekeeper) writer + compaction
│   │   │   │   ├── clickhouse_silver_adapter.py     # Optional ArrowStream ClickHouse sink & <50ms query adapter
│   │   │   │   ├── composite_silver_sink.py         # Dual-sink: S3 Iceberg archive + ClickHouse hot serving
│   │   │   │   └── duckdb_query_adapter.py          # Read-only DuckDB query adapter for Quarantine/Iceberg
│   │   │   └── pipeline/
│   │   │       ├── process_bronze_batch.py          # End-to-end Bronze -> Silver + Quarantine coordinator
│   │   │       └── reprocess_quarantine.py          # Surgical Quarantine replay & dry-run diff
│   │   └── tests/
│   │       ├── unit/                                # DST 23h/25h, rollover, OBIS, reconciliation tests
│   │       └── golden_fixtures/                     # Anonymized CMEP, MultiSpeak XML, ZONOS JSON files
│   │
│   ├── integrena-connectors/                        # LAYER 1B: Hexagonal Utility Protocol & Vendor Adapters
│   │   ├── pyproject.toml
│   │   ├── src/integrena_connectors/
│   │   │   ├── ports/
│   │   │   │   ├── hes_connector_port.py            # HesConnectorPort
│   │   │   │   ├── mdm_egress_port.py               # MdmEgressPort
│   │   │   │   ├── erp_connector_port.py            # ErpConnectorPort
│   │   │   │   ├── oms_publisher_port.py            # OmsPublisherPort
│   │   │   │   ├── delivery_ledger_port.py          # Two-Phase Outbound Delivery Ledger Port
│   │   │   │   └── secret_provider_port.py          # SecretProviderPort (Mounted K8s ESO tmpfs / Vault / Env — zero cloud SDK)
│   │   │   ├── transports/
│   │   │   │   ├── http_rest_client.py              # Pooled httpx + OAuth2 single-flight + 429 Retry-After + CB
│   │   │   │   ├── soap_mtls_client.py              # SOAP 1.1/1.2 + WS-Security + mTLS + XXE protection
│   │   │   │   ├── kafka_transport.py               # aiokafka producer/consumer + Schema Registry + meter_serial key
│   │   │   │   ├── sftp_client.py                   # Outbound SFTP delivery (AWS Transfer handles inbound)
│   │   │   │   └── claim_check_router.py            # <=10MB Kafka vs >10MB S3/SFTP claim-check spillover
│   │   │   ├── hes/
│   │   │   │   ├── landis_gyr.py
│   │   │   │   ├── itron.py
│   │   │   │   ├── zonos.py
│   │   │   │   ├── siemens.py
│   │   │   │   └── sensus.py
│   │   │   ├── enterprise/
│   │   │   │   ├── oracle_mdm.py
│   │   │   │   ├── sap_isu.py
│   │   │   │   ├── itron_ee.py
│   │   │   │   └── oms_generic.py
│   │   │   └── ledger/
│   │   │       └── two_phase_delivery_executor.py   # Idempotent Phase-1 lock -> send -> Phase-2 ack wrapper
│   │   └── tests/unit/
│   │
│   ├── integrena-runtime/                           # LAYER 2: Persistence, Temporal Bootstrap, Kafka & Replay
│   │   ├── pyproject.toml
│   │   ├── src/integrena_runtime/
│   │   │   ├── config/
│   │   │   │   └── cell_settings.py                 # Typed env & YAML config loader (zero runtime AWS discovery)
│   │   │   ├── db/
│   │   │   │   ├── engine.py                        # Centralized SQLAlchemy async engine & UnitOfWork
│   │   │   │   ├── models/                          # Explicit ORM models (meter_assets, extraction_*, batch_manifests,
│   │   │   │   │                                    #   delivery_ledger, outages, raw_event_audit, audit_log)
│   │   │   │   ├── repositories/                    # Explicit dot-notation Data Mappers (zero getattr/reflection)
│   │   │   │   └── migrations/                      # Single V1 Alembic migration file (env.py + versions/0001_*.py)
│   │   │   ├── correlation/
│   │   │   │   └── three_tier_resolver.py           # Explicit -> Solicited slice window -> Unsolicited drop
│   │   │   ├── temporal/
│   │   │   │   ├── worker_factory.py                # Bulkhead worker bootstrap (ami-bulk / commands-erp / hes-*)
│   │   │   │   ├── activities/                      # Reusable core Temporal activities (AMI, HES, MDM, Cert Health)
│   │   │   │   └── maintenance/                     # Iceberg compaction, S3 asset snapshot export, Cert expiry cron
│   │   │   ├── storm/
│   │   │   │   ├── microbatch_consumer.py           # High-speed Kafka storm consumer (1,000 events -> PG COPY + OMS)
│   │   │   │   └── feeder_escalation_sweep.py       # Scheduled Postgres SKIP LOCKED escalation sweeper
│   │   │   ├── replay/
│   │   │   │   ├── replay_coordinator.py            # 4-Stage Surgical Replay (Source / Bronze / Quarantine / Silver)
│   │   │   │   └── preview_diff_service.py          # Read-only Dry-Run Replay Diff service
│   │   │   ├── secrets/
│   │   │   │   └── mounted_secrets_provider.py      # K8s ESO tmpfs / Vault / Env secret loader + mTLS cert expiry inspector
│   │   │   └── observability/
│   │   │       ├── logging.py                       # structlog + PII/Secret scrubber (zero stdlib logging)
│   │   │       └── telemetry.py                     # OpenTelemetry traces & Prometheus SLI/SLO metrics
│   │   └── tests/
│   │       ├── unit/
│   │       └── integration/                         # Real Postgres (nested SAVEPOINT), Redpanda, MinIO, Polaris, Temporal
│   │
│   └── ui-kit/                                      # Shared React 19 + Radix UI + shadcn + Tailwind v4 primitives
│       ├── package.json                             # (Ported from @soopa/ui)
│       └── src/
│
├── apps/
│   ├── ops-api/                                     # Pure HTTP Energy Operations Cockpit API (FastAPI — zero loops)
│   │   ├── pyproject.toml
│   │   ├── src/integrena_ops_api/
│   │   │   ├── main.py                              # FastAPI app factory + OTel middleware
│   │   │   ├── dependencies.py                      # DI Composition Root
│   │   │   ├── auth/
│   │   │   │   ├── oidc_verifier.py                 # Entra ID / Okta JWKS verifier
│   │   │   │   └── rbac.py                          # Fail-closed 503 RBAC (viewer/operator/replay_admin/auditor)
│   │   │   ├── dtos/                                # Pydantic HTTP request/response DTOs
│   │   │   ├── use_cases/                           # Co-located CQRS queries & commands (search, lineage, replay)
│   │   │   └── routers/
│   │   │       ├── health_router.py                 # /api/v1/health/overview
│   │   │       ├── lineage_router.py                # /api/v1/lineage/search (Global <2s Support Search)
│   │   │       ├── pipelines_router.py              # /api/v1/pipelines (Visual Pipeline Graph + live metrics)
│   │   │       ├── extractions_router.py            # /api/v1/extractions (Live Temporal query + slice replay)
│   │   │       ├── batches_router.py                # /api/v1/batches + /quarantine + /raw-snippet (Byte-Range)
│   │   │       ├── deliveries_router.py             # /api/v1/deliveries + /replay + /preview-diff
│   │   │       ├── outages_router.py                # /api/v1/outages (Feeder-grouped storm view)
│   │   │       ├── connections_router.py            # /api/v1/connections/health (mTLS expiry + circuit breakers)
│   │   │       └── audit_router.py                  # /api/v1/audit-log
│   │   └── tests/
│   │
│   └── ops-ui/                                      # Energy Operations Cockpit UI (React 19 + TS + TanStack + Tailwind v4)
│       ├── package.json                             # (~80% ported from @soopa/ip-ui)
│       ├── tsconfig.json
│       ├── vite.config.ts
│       └── src/
│           ├── domain/                              # Pure TS models & enums
│           ├── ports/                               # Repository & navigation interfaces
│           ├── adapters/http/                       # Typed HTTP client + Zod schemas + mappers
│           ├── application/                         # TanStack Query keys & hooks
│           ├── presentation/
│           │   ├── layout/                          # Shell, Global <2s Search Bar, Entra ID user menu
│           │   ├── health/                          # Grid Integration Health Overview page
│           │   ├── pipelines/                       # Live Visual Pipeline Graph (ported VisualStitchPipeline)
│           │   ├── extractions/                     # Extraction Jobs & Slice Tracker ("19/21 slices")
│           │   ├── lineage/                         # Meter Lineage Waterfall + Stage Payload Viewer (Raw/Silver/Wire)
│           │   ├── quarantine/                      # Quarantine & Pre-VEE Workbench
│           │   ├── replay/                          # 4-Stage Surgical Replay + Dry-Run Side-by-Side Diff Dialog
│           │   ├── outages/                         # Storm Outage & Feeder Escalation Monitor
│           │   └── connections/                     # Endpoint, mTLS Cert Expiry & Circuit-Breaker Health
│           ├── routes/                              # TanStack Router file-based routes
│           └── testing/                             # In-memory fakes & Vitest fixtures
│
├── simulators/                                      # Zero-external-dependency utility simulators & chaos benchmarks
│   ├── landis_sim/                                  # REST + CMEP CSV generator
│   ├── itron_sim/                                   # MultiSpeak SOAP 1.2 + 2 GB XML stream generator
│   ├── zonos_sim/                                   # ZONOS DLMS/OBIS JSON profile generator
│   ├── siemens_sim/                                 # EnergyIP REST/NDJSON simulator
│   ├── mdm_sap_sim/                                 # Kafka/S3/SOAP receiver + 429/503 chaos injector
│   └── storm_chaos_bench/                           # 10M-meter backfill + simultaneous 500K Last-Gasp storm test
│
├── docker/
│   ├── Dockerfile.runtime                           # Base Python 3.13 + Polars + Arrow + Temporal image
│   ├── Dockerfile.ops-api                           # Pre-built FastAPI Ops API image
│   ├── Dockerfile.ops-ui                            # Pre-built static Nginx Ops UI image
│   └── docker-compose.local.yml                     # Postgres 16 + Temporal + Redpanda + MinIO + Polaris + ClickHouse + LGTM
│
├── .env.example                                     # Single Source of Truth local & CI environment config
├── pyproject.toml                                   # uv workspace root + ruff + mypy --strict + pytest config
├── pnpm-workspace.yaml                              # pnpm workspace for apps/ops-ui + packages/ui-kit
└── tach.toml                                        # Enforced acyclic dependency graph across all packages
```

---

## 3. Repo 2: `integrena-infra` — Cloud-Agnostic Helm & Multi-Cloud/On-Prem Bootstrap

*(Full specification in [11_cloud_agnostic_and_onprem_deployment_architecture.md](./11_cloud_agnostic_and_onprem_deployment_architecture.md))*

```text
integrena-infra/
├── charts/integrena-cell/                           # Universal K8s Helm Chart (EKS / AKS / GKE / OpenShift / Bare-Metal)
├── providers/
│   ├── aws/                                         # Thin AWS bootstrap (VPC, EKS, RDS, MSK, S3 WORM, KMS, ESO)
│   ├── azure/                                       # Thin Azure bootstrap (VNet, AKS, PG Flex, Event Hubs, Blob, Key Vault)
│   ├── gcp/                                         # Thin GCP bootstrap (VPC, GKE, Cloud SQL, Kafka, GCS, Secret Manager)
│   └── onprem/                                      # On-Prem K8s Operators (CloudNativePG, Strimzi/Redpanda, MinIO, OpenBao, Keycloak)
├── airgap-bundle/                                   # Offline Cosign-signed image + Helm tarball packager & verifier
├── shared-services/                                 # Internal software factory (OCI container + Helm + PyPI registry)
└── tests/                                           # helm unittest + kubeconform + IaC security contract tests
```

---

## 4. Repos 3..N: `utility-<customer>` — Complete Directory Tree

Example: `utility-acme-power` (identical structure used by `utility-reference-sandbox`):

```text
utility-acme-power/
├── .github/
│   └── workflows/
│       ├── ci.yml                                   # ruff + mypy --strict + pytest + Temporal Replayer history gate
│       ├── provision-infra.yml                      # Stateful cell-infra stack (CAB manual approval for prod)
│       └── deploy-apps.yml                          # Stateless cell-apps stack (Dev -> QA -> UAT -> Prod)
├── src/utility_acme/
│   ├── __init__.py
│   ├── pipeline_manifest.py                         # Registers static PipelineGraphSpec nodes/edges for ops-ui
│   ├── flows/                                       # Plain Python Temporal Workflows (Git-diffable, unit-tested)
│   │   ├── mdm_hes_extract.py                       #   Parent + per-HES Child Workflow (streaming/consolidated)
│   │   ├── ami_batch_ingest.py                      #   S3 Bronze drop -> Polars Silver -> MDM Kafka/S3
│   │   ├── sap_isu_billing_sync.py                  #   Transactional billing reads & meter swaps -> SAP IS-U
│   │   └── maximo_work_order_sync.py                #   Transactional Field Work Order <-> CIS sync
│   ├── mappers/                                     # Utility-specific SAP Z-table & business rules (100% pure Python)
│   │   ├── sap_isu_z_tables.py
│   │   └── oracle_mdm_projections.py
│   └── workers/                                     # Physically isolated bulkhead entrypoints (1 container per role)
│       ├── storm_outage_worker.py                   #   Kafka micro-batch -> PG COPY + <1s OMS publish
│       ├── ami_bulk_worker.py                       #   Temporal ami-bulk worker (high-RAM Polars/Arrow)
│       └── command_erp_worker.py                    #   Temporal commands-erp + hes-* rate-limited workers
├── config/                                          # Non-secret declarative config per environment
│   ├── base.yaml                                    #   Shared SLAs, OBIS mappings, retry policies
│   ├── dev.yaml                                     #   Dev endpoints, Kafka topics, HES concurrency limits
│   ├── qa.yaml
│   ├── uat.yaml
│   └── prod.yaml                                    #   Secrets NEVER stored here (logical secret_ref keys mounted via K8s ESO)
├── deploy/                                          # Customer's live deployment (AWS / Azure / GCP / On-Prem K8s)
│   ├── helm/                                        #   Overrides integrena-infra/charts/integrena-cell==1.x.y
│   │   ├── values-base.yaml
│   │   ├── values-dev.yaml
│   │   ├── values-qa.yaml
│   │   └── values-prod.yaml
│   └── infra/                                       #   Thin provider stack calling ONE of providers/{aws,azure,onprem}
│       ├── main.tf (or __main__.py)
│       ├── dev.tfvars
│       ├── qa.tfvars
│       └── prod.tfvars
├── tests/
│   ├── unit/                                        # Pure mapper & Temporal time-skipping workflow tests
│   ├── replay_histories/                            # Exported prod Temporal JSON histories for CI Replayer gate
│   └── fixtures/                                    # Sanitized utility sample payloads (CMEP / MultiSpeak / ZONOS)
├── Dockerfile                                       # FROM ecr/integrena-runtime:1.x.y + COPY src/ config/
├── pyproject.toml                                   # Pins integrena-* == 1.x.y (explicit CAB-approved upgrades)
└── README.md                                        # Utility runbook (contacts, CAB freeze dates, SLAs)
```

---

## 5. Strict Placement & Anti-Entropy Rules (Enforced in CI)

1. **Zero Circular Imports (`tach.toml`):** `integrena-canonical` → `{integrena-ami, integrena-connectors}` → `integrena-runtime` → `apps/ops-api`. Never import upward.
2. **Co-Located CQRS DTOs:** Command and Query frozen dataclasses live directly inside the Use Case file that handles them (`apps/ops-api/src/integrena_ops_api/use_cases/*.py`) — never create a monolithic `dto.py` god file.
3. **Zero Utility-Specific Hardcoding in `integrena-core`:** Custom SAP Z-tables, customer-specific tariff schedules, and customer sample meter data belong **strictly** inside `utility-<customer>`, never in `integrena-core`.
4. **One Single Development Migration File:** Keep a single clean `0001_initial_utility_cell_schema.py` inside `packages/integrena-runtime/src/integrena_runtime/db/migrations/versions/` during active V1 development, amended in place until first production utility cutover.
5. **Single Image per Utility, Multiple Entrypoints:** `utility-<customer>/Dockerfile` builds **one** immutable Cosign-signed OCI image per release, deployed as physically isolated Kubernetes Deployments via distinct command entrypoints (`storm_outage_worker`, `ami_bulk_worker`, `command_erp_worker`).
