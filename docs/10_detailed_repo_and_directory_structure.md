# 10 — Complete Repository & File-by-File Directory Structure Blueprint

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Companion Doc:** [01_repo_topology_and_packaging.md](./01_repo_topology_and_packaging.md)  
**Purpose:** Exact, build-ready directory and file layout for all repositories in the Integrena `2 + N` cloud-agnostic ecosystem so engineers and automation maintain zero structural drift.

---

## 1. Repository Inventory (`2 + N` + Reference Sandbox)

| Repo Name | Count | Owner | Purpose & Publishing Artifacts |
| :--- | :--- | :--- | :--- |
| **`integrena-core`** | **1** | Core App Engineering | Reusable Energy Application IP: 14 Python workspace packages (`packages/*`, `platform/*`, `solutions/*`, `apps/api`), React 19 `apps/web` + `packages/ui`, Cosign-signed OCI images (`runtime`, `api`, `web`), simulators, and docs. **Zero cloud-vendor SDKs or IaC code.** |
| **`integrena-infra`** | **1** | Cloud & Platform Security | Universal Cloud-Agnostic **Kubernetes Helm Chart (`charts/integrena-cell`)**, thin provider bootstraps (`providers/{aws,azure,gcp,onprem}`), Air-Gap Offline Bundle toolkit, and internal `shared-services` registry. |
| **`utility-<customer>`** *(e.g. `utility-acme-power`)* | **N** *(1 per utility)* | Utility Delivery Team (+ optional utility engineers) | Single-tenant utility flows (plain Python Temporal workflows), custom SAP/MDM mappings, Helm values (`dev`/`qa`/`uat`/`prod`), and thin provider infra pinning `integrena-infra==1.x.y`. |
| **`utility-reference-sandbox`** | **1** | Core Platform Engineering (CI) | Golden cookiecutter template & E2E/10M-meter release-certification repo matching `utility-<customer>` 1:1. |

---

## 2. Repo 1: `integrena-core` — Complete Directory Tree

```text
integrena-core/
├── .agents/
│   ├── AGENTS.md                                    # Architectural laws (Hexagonal, Option B purity, typing, TDD, OTel)
│   └── skills/                                      # Role playbooks (architect, backend-engineer, frontend, infra, qa)
├── .github/
│   └── workflows/
│       ├── ci-python.yml                            # uv + ruff + mypy --strict + tach check + semgrep + pytest + coverage
│       ├── ci-frontend.yml                          # pnpm + tsc + oxlint + vitest + build
│       └── release.yml                              # SemVer tag -> Private PyPI wheels + Cosign-signed OCI images
├── .semgrep/
│   └── integrena-rules.yml                          # Cloud-agnostic & enterprise static analysis rules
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
├── packages/                                        # DOMAIN, COLUMNAR ENGINE, CONNECTORS & UI
│   ├── canonical/                                   # LAYER 0: canonical — 100% Pure Stdlib (ZERO external deps)
│   │   ├── pyproject.toml
│   │   ├── src/canonical/
│   │   │   ├── __init__.py
│   │   │   ├── py.typed
│   │   │   ├── aggregate.py                         # AggregateRoot base + domain event collector
│   │   │   ├── result.py                            # Result[T, E] + typed DomainError
│   │   │   ├── ids.py                               # Prefix IDs (ig_mtr_, ig_bat_, ig_job_, ig_slc_, ig_dlv_, ig_out_)
│   │   │   ├── types.py                             # JsonPrimitive / JsonValue / JsonDict
│   │   │   ├── enums.py                             # HesVendor, ProfileType, ReadingKind, QualityFlag, QuarantineReasonCode
│   │   │   ├── obis.py                              # IEC 62056-61 DLMS/COSEM OBIS parser & registry (tariff_tier 0..8)
│   │   │   ├── ports.py                             # MeterAssetRepositoryPort, BatchManifestRepositoryPort
│   │   │   ├── models/
│   │   │   │   ├── meter_asset.py                   # SCD Type-2 MeterAsset + Grid Topology (transformer_id, feeder_id)
│   │   │   │   ├── meter_reading.py                 # CanonicalMeterReading (capturedAt vs measuredAt, revision, statusWord)
│   │   │   │   ├── batch_manifest.py                # BatchManifest + Zero-Loss Reconciliation invariant
│   │   │   │   ├── extraction.py                    # MdmExtractCommand, ExtractionJob, ExtractionSlice
│   │   │   │   ├── outage.py                        # OutageEvent, OutageRecord, FeederOutageCluster
│   │   │   │   ├── transactional.py                 # ServiceOrder, WorkOrder, CrosswalkLink
│   │   │   │   └── pipeline_graph.py                # Static PipelineGraphSpec for live UI visualization
│   │   │   └── events/
│   │   │       └── domain_events.py                 # Pure frozen dataclass domain events
│   │   └── tests/unit/                              # Zero-mock pure domain, OBIS & AST architecture guard tests
│   │
│   ├── ami/                                         # LAYER 1A: ami — 100% Source- & Sink-Agnostic Polars/PyArrow Engine
│   │   ├── pyproject.toml                           # ONLY deps: canonical, polars, pyarrow, structlog
│   │   ├── src/ami/
│   │   │   ├── __init__.py
│   │   │   ├── py.typed
│   │   │   ├── ports/                               # Hexagonal Ports (ZERO concrete storage/parser/sink imports)
│   │   │   │   ├── storage.py                       #   ObjectStoragePort, DecompressionLimits, BatchFlusherPort, build_partitioned_key
│   │   │   │   ├── parsers.py                       #   AmiVendorParserPort, VendorParserRegistryPort
│   │   │   │   └── sinks.py                         #   SilverReadingsSinkPort, QuarantineSinkPort, SilverReadingsQueryPort,
│   │   │   │                                        #   ArrowStreamTransportPort, MeterAssetSnapshotPort
│   │   │   ├── schemas/
│   │   │   │   └── arrow_schemas.py                 #   RAW_PARSED, SILVER_READINGS, QUARANTINE_READINGS, METER_ASSET_SNAPSHOT
│   │   │   │                                        #   + Parquet & Arrow IPC bomb guards
│   │   │   ├── codecs.py                            #   Native PyArrow C++ streaming GZIP/ZSTD codecs (bounded 64 KiB + EOF checks)
│   │   │   ├── coalescer.py                         #   Lock-free-flush MicroBatchCoalescer with BaseException/CancelledError restore
│   │   │   ├── registry.py                          #   Pure vendor-agnostic VendorParserRegistry (register / register_or_replace)
│   │   │   ├── vee/
│   │   │   │   ├── policy.py                        #   VeePolicy, StormOutagePolicy, BatchAccountingCounts, PreVeeResult
│   │   │   │   ├── timezone_dst.py                  #   UTC + Meter IANA TZ + DST 23h/25h disambiguation
│   │   │   │   ├── rollover.py                      #   Exact Decimal 5/6-digit dial rollover helpers (Result-returning)
│   │   │   │   ├── outage_cluster.py                #   Storm-safe Feeder/Transformer/Single-Meter outage clusterer
│   │   │   │   └── engine.py                        #   Vectorized Polars Pre-VEE engine (exact Decimal(38,12), SCD-2 join, zero-loss)
│   │   │   └── pipeline/
│   │   │       ├── process_bronze_batch.py          #   Crash-safe Bronze -> Silver + Quarantine coordinator (batch-scoped assets)
│   │   │       └── reprocess_quarantine.py          #   Surgical Quarantine replay (ReprocessMode, SchemaErrorPolicy, preview/commit)
│   │   └── tests/unit/                              # Pure unit tests + subprocess zero-connector isolation guard
│   │
│   ├── connectors/                                  # LAYER 1B: connectors — Concrete Parsers, Storage, Sinks & Protocols
│   │   ├── pyproject.toml                           # Deps: canonical, ami, secret-store, obstore, pyiceberg, duckdb, lxml, httpx
│   │   ├── src/connectors/
│   │   │   ├── __init__.py
│   │   │   ├── py.typed
│   │   │   ├── storage/                             # Cloud-Agnostic Object Storage Adapters (zero cloud SDKs)
│   │   │   │   ├── filesystem.py                    #   Async POSIX FileSystemObjectStorage (CWE-22 containment, atomic writes)
│   │   │   │   └── obstore_adapter.py               #   Async Rust ObstoreObjectStorage (S3 / MinIO / ADLS / GCS / file / memory)
│   │   │   ├── parsers/                             # Streaming BinaryIO Vendor HES Parsers
│   │   │   │   ├── _batch_builder.py                #   Bounded JSON/CSV/XML byte-span scanners, XXE/DTD guard, shared dispatch
│   │   │   │   ├── zonos.py                         #   ZONOS DLMS/OBIS JSON profile parser
│   │   │   │   ├── landis_gyr.py                    #   Landis+Gyr MultiSpeak XML / JSON / CSV parser
│   │   │   │   ├── itron.py                         #   Itron OpenWay / ChoiceConnect XML / JSON / CSV parser
│   │   │   │   ├── siemens.py                       #   Siemens EnergyIP XML / JSON / CSV parser
│   │   │   │   ├── canonical_generic.py             #   Canonical Parquet / JSON / NDJSON / CSV parser
│   │   │   │   └── factory.py                       #   default_vendor_parser_registry()
│   │   │   ├── sinks/                               # Swappable Silver Sinks & Read-Only Query Adapters
│   │   │   │   ├── parquet_sink.py                  #   Partitioned ZSTD Parquet Silver & Quarantine sink
│   │   │   │   ├── iceberg_sink.py                  #   PyIceberg REST Catalog ACID sink (snapshot batch_id idempotency, close())
│   │   │   │   ├── clickhouse_sink.py               #   Chunked ClickHouse ArrowStream IPC sink (dedup_token)
│   │   │   │   ├── composite_sink.py                #   Multi-sink fan-out with Parquet-only compensating rollback
│   │   │   │   └── duckdb_query.py                  #   Async DuckDB read-only Parquet pushdown + compressed Bronze snippets
│   │   │   ├── olap/                                # ClickHouse HTTP ArrowStream Transport
│   │   │   │   ├── ports/olap_client_port.py
│   │   │   │   ├── domain/exceptions.py
│   │   │   │   └── adapters/clickhouse_adapter.py   #   Zero-ORM httpx ArrowStream transport + insert_deduplication_token
│   │   │   ├── transports/                          # (Phase 3) http_rest, soap_wssec_mtls, kafka_transport, sftp_client, claim_check
│   │   │   ├── hes/                                 # (Phase 3) Outbound HES command adapters (landis_gyr, itron, zonos, siemens, sensus)
│   │   │   ├── enterprise/                          # (Phase 3) oracle_mdm, sap_isu, itron_ee, oms_generic
│   │   │   └── ledger/                              # (Phase 3) two_phase_delivery_executor.py
│   │   └── tests/unit/                              # Storage security, parser DoS/XXE, Iceberg/ClickHouse/DuckDB & pipeline tests
│   │
│   └── ui/                                          # @integrena/ui — Shared React 19 + Radix UI + shadcn + Tailwind v4 primitives
│       ├── package.json
│       └── src/
│
├── platform/                                        # SINGLE-CAPABILITY INFRASTRUCTURE LIBRARIES
│   ├── config/                                      # config: Typed Utility Cell env & YAML config (zero runtime cloud discovery)
│   │   ├── pyproject.toml
│   │   ├── src/config/settings.py
│   │   └── tests/unit/
│   ├── observability/                               # observability: OTel traces/metrics + structlog + PII/secret scrubber
│   │   ├── pyproject.toml
│   │   ├── src/observability/
│   │   │   ├── ports/outbound/{logger_port,metrics_port,tracer_port}.py
│   │   │   ├── adapters/outbound/{structlog_logger,otel_metrics,otel_tracer,noop}.py
│   │   │   └── provider.py
│   │   └── tests/unit/
│   ├── secrets/                                     # secret-store: SecretProviderPort + K8s ESO ..data symlink-safe tmpfs loader
│   │   ├── pyproject.toml
│   │   ├── src/secret_store/{ports,mounted_secrets_provider}.py
│   │   └── tests/unit/
│   ├── security/                                    # security: SSRF URL policy, HMAC-SHA256 webhooks, O(N) PII/secret scrubber
│   │   ├── pyproject.toml
│   │   ├── src/security/
│   │   └── tests/unit/
│   ├── database/                                    # database: Centralized SQLAlchemy async engine, UoW, PG16 repos, Alembic
│   │   ├── pyproject.toml
│   │   ├── alembic.ini
│   │   ├── migrations/
│   │   │   ├── env.py
│   │   │   └── versions/0001_initial_utility_cell_schema.py   # Single V1 development migration file
│   │   ├── src/database/
│   │   │   ├── {constants,exceptions,interceptors,models,provider,uow,utils,bulk_ingestor}.py
│   │   │   └── repositories/{meter_asset,batch_manifest,crosswalk,delivery_ledger,extraction_job,outage,service_order,work_order}_repository.py
│   │   └── tests/{unit,integration}/                # Unit mapper/state-machine tests + real PG16 SAVEPOINT integration tests
│   ├── strace/                                      # strace: Unified trace events, lineage aggregation & chunked retention
│   │   ├── pyproject.toml
│   │   ├── src/strace/
│   │   │   ├── domain/{enums,lineage,replay,trace_event}.py
│   │   │   └── {orm,ports,repository,retention}.py
│   │   └── tests/{unit,integration}/
│   ├── replay/                                      # replay: Audited surgical replay coordinator & PostgreSQL repository
│   │   ├── pyproject.toml
│   │   ├── src/replay/
│   │   │   ├── domain/{dtos,enums,exceptions}.py
│   │   │   └── {ports,repository,coordinator}.py
│   │   └── tests/{unit,integration}/
│   ├── pubsub/                                      # pubsub: 100% domain-agnostic multi-broker ports, registry, kafka:// (librdkafka) & memory://
│   │   ├── pyproject.toml
│   │   ├── src/pubsub/
│   │   │   ├── {domain,ports,registry,topics}.py
│   │   │   └── adapters/{kafka/{_auth,publisher,consumer,plugin}.py,memory.py}
│   │   └── tests/unit/
│   └── temporal/                                    # temporal: 100% domain-agnostic Temporal runtime, worker pool, 2 MB guard & Replayer
│       ├── pyproject.toml
│       ├── src/temporal/
│       │   └── {contracts,errors,runtime,replayer}.py
│       └── tests/unit/
│
├── solutions/                                       # REUSABLE VERTICAL SOLUTION ACCELERATORS (Engine -> Solution Boundary)
│   └── energy/                                      # energy: Reusable Energy flows imported/extended by Solution Engineers
│       ├── pyproject.toml
│       ├── src/energy/
│       │   ├── contracts/                           #   UtilityTopic, UtilityTaskQueue, per-flow DTOs, PipelineGraphSpec
│       │   ├── workflows/                           #   100% deterministic workflows (MdmHesExtract, HesVendorExtractChild, OutageEscalationSweep, ServiceOrderSync, WorkOrderSync, MeterAssetSync)
│       │   ├── activities/                          #   ISP-segregated DI activities + 3-tier Bronze/Slice correlation resolver
│       │   ├── storm_worker/                        #   StormOutageMicroBatchProcessor (zero per-meter Temporal starts)
│       │   └── workers/                             #   Physically isolated bulkhead worker pool builders (per-HES rate limits)
│       └── tests/{unit,integration}/                #   Pure unit tests + Temporal time-skipping & Replayer integration tests
│
├── apps/
│   ├── api/                                         # Pure HTTP Energy Operations Cockpit API (Composition Root — zero loops)
│   │   ├── pyproject.toml
│   │   ├── src/api/
│   │   │   ├── main.py                              # FastAPI app factory + OTel middleware
│   │   │   ├── dependencies.py                      # (Phase 4) DI Composition Root assembling packages/* & platform/*
│   │   │   ├── auth/                                # (Phase 4) OIDC JWKS verifier + fail-closed 503 hierarchical RBAC
│   │   │   ├── dtos/                                # (Phase 4) Pydantic HTTP request/response DTOs
│   │   │   ├── use_cases/                           # (Phase 4) Co-located CQRS queries & commands (search, lineage, replay)
│   │   │   └── routers/                             # (Phase 4) health, lineage, pipelines, extractions, batches, deliveries, outages, connections, audit
│   │   └── tests/
│   │
│   └── web/                                         # Energy Operations Cockpit UI (React 19 + TS + TanStack + Tailwind v4)
│       ├── package.json
│       ├── tsconfig.json
│       ├── vite.config.ts
│       └── src/
│           ├── domain/                              # Pure TS models & enums
│           ├── ports/                               # Repository & navigation interfaces
│           ├── adapters/http/                       # Typed HTTP client + Zod schemas + mappers
│           ├── application/                         # TanStack Query keys & hooks
│           ├── presentation/                        # layout, health, pipelines, extractions, lineage, quarantine, replay, outages, connections
│           ├── routes/                              # TanStack Router file-based routes
│           └── testing/                             # In-memory fakes & Vitest fixtures
│
├── scripts/
│   └── check_coverage.py                            # Per-package coverage enforcer (>=90% canonical, >=80% all other packages)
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
│   ├── Dockerfile.runtime                           # Base Python 3.13 worker OCI image (all core wheels installed)
│   ├── Dockerfile.api                               # Pre-built FastAPI Ops API image
│   ├── Dockerfile.web                               # Pre-built static Nginx Ops UI image
│   └── docker-compose.local.yml                     # Postgres 16 + Temporal + Redpanda + MinIO + Polaris + ClickHouse + LGTM
│
├── .env.example                                     # Single Source of Truth local & CI environment config
├── pyproject.toml                                   # uv workspace root + ruff + mypy --strict + pytest config
├── pnpm-workspace.yaml                              # pnpm workspace for apps/web + packages/ui
└── tach.toml                                        # Enforced acyclic dependency graph across all 14 Python packages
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
│   ├── pipeline_manifest.py                         # Registers static PipelineGraphSpec nodes/edges for web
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
├── Dockerfile                                       # FROM registry/integrena-runtime:1.x.y + COPY src/ config/
├── pyproject.toml                                   # Pins integrena-* == 1.x.y (explicit CAB-approved upgrades)
└── README.md                                        # Utility runbook (contacts, CAB freeze dates, SLAs)
```

---

## 5. Strict Placement & Anti-Entropy Rules (Enforced in CI)

1. **Zero Circular Imports (`tach.toml`):** `packages/canonical` → `{packages/ami, platform/secret_store, platform/database}` → `{packages/connectors, platform/strace, platform/replay}` → `apps/api`. Never import upward; `packages/ami` MUST NEVER depend on `packages/connectors` or any concrete storage/parser/sink library.
2. **Co-Located CQRS DTOs:** Command and Query frozen dataclasses live directly inside the Use Case file that handles them (`packages/ami/src/ami/pipeline/*.py`, `apps/api/src/api/use_cases/*.py`) — never create a monolithic `dto.py` god file.
3. **Zero Utility-Specific Hardcoding in `integrena-core`:** Custom SAP Z-tables, customer-specific tariff schedules, and customer sample meter data belong **strictly** inside `utility-<customer>`, never in `integrena-core`.
4. **One Single Development Migration File:** Keep a single clean `0001_initial_utility_cell_schema.py` inside `platform/database/migrations/versions/` during active V1 development, amended in place until first production utility cutover.
5. **Single Image per Utility, Multiple Entrypoints:** `utility-<customer>/Dockerfile` builds **one** immutable Cosign-signed OCI image per release, deployed as physically isolated Kubernetes Deployments via distinct command entrypoints (`storm_outage_worker`, `ami_bulk_worker`, `command_erp_worker`).
