# Integrena Core (`integrena-core`)

**Cloud-Agnostic, Single-Tenant-by-Infrastructure Integration Platform & Energy Solution**

Integrena Core is the versioned application engine powering enterprise and utility integrations across **AWS, Microsoft Azure, GCP, Private Cloud, and Air-Gapped On-Premises Data Centers** with zero cloud-vendor SDK lock-in.

## Architecture Documentation
See the complete 12-document architecture suite in [docs/00_master_architecture_plan.md](./docs/00_master_architecture_plan.md).

## Workspace Layout (Strict 2-Layer Capability Architecture)

### Layer 1 — Industry-Agnostic Platform Capabilities (`platform/`)
Every directory under `platform/` owns **one industry-agnostic capability** (named strictly by what it does, with zero vertical/industry imports):

* `platform/seedwork` (`seedwork`) — Pure DDD primitives (`Result[T, E]`, `DomainError` taxonomy, `AggregateRoot`, `DomainEvent`, deeply-frozen JSON types, prefix IDs, shared UTC/SHA-256 validators)
* `platform/config` (`config`) — Typed Utility Cell environment & YAML configuration settings
* `platform/observability` (`observability`) — OpenTelemetry traces/metrics + `structlog` structured logging & secret scrubbing
* `platform/secret_store` (`secret-store`) — `SecretProviderPort` + Kubernetes ESO `..data` symlink-safe mounted secrets provider
* `platform/security` (`security`) — AES-GCM token cipher, SSRF IP/DNS guard, XML secret scrubbing, and webhook signature verification
* `platform/authz` (`authz`) — 4-Layer Local PDP authorization engine (fail-closed OIDC JWKS, L1 cache, capability evaluation)
* `platform/database` (`database`) — Domain-agnostic SQLAlchemy 2.0 async engine, `DeclarativeBase`, Unit of Work, `run_db_read`/`run_db_write_result` session runners, `COPY` bulk ingestor, and DB error interceptors
* `platform/pubsub` (`pubsub`) — Cloud-agnostic Kafka/Redpanda Pub/Sub ports, stream trigger registry, and memory/Kafka adapters
* `platform/temporal` (`temporal`) — Domain-agnostic Temporal runtime, sandbox-pure `@workflow_tier` / `@activity_tier` registry, startup discovery, schedules, inspector, and Replayer
* `platform/strace` (`strace`) — Unified trace event ORM/lineage model, multi-stage aggregation, and chunked retention sweeper
* `platform/replay` (`replay`) — 4-stage audited surgical replay coordinator, `ReplayLedgerRecord` ORM, and PostgreSQL repository
* `platform/notification` (`notification`) — 3-stage industry-agnostic notification engine (preferences, templates, routes, deliveries, Temporal dispatch workflows)
* `platform/audit` (`audit`) — Immutable operator audit log (`audit_log`) and inbound raw event audit (`raw_event_audit`)
* `platform/connections` (`connections`) — External endpoint registry (`connections`), sync entity configs, sync runs, distributed OAuth2 token store, and `PipelineGraphSpec`
* `platform/delivery_ledger` (`delivery-ledger`) — Two-phase crash-safe idempotent outbound delivery ledger (`delivery_ledger`) and `TwoPhaseDeliveryExecutor`
* `platform/entity_map` (`entity-map`) — Global Entity Map (`global_entity_map`) cross-system canonical/external identity mapping
* `platform/webhooks` (`webhooks`) — Unified inbound webhook endpoint registry, event routing, and discriminator resolution
* `platform/storage` (`storage`) — Pure `ObjectStoragePort`, decompression-bomb-safe PyArrow `StorageCodec`, `ClaimCheckRouter`, and cloud-agnostic `storage.adapters` (`ObstoreObjectStorage`, `FileSystemObjectStorage`)
* `platform/sftp` (`sftp`) — Hardened `SftpTransferPort` and atomic temp-upload + rename `SftpOutboundClient`
* `platform/http_client` (`http-client`) — Hardened IP-pinned SSRF `ResilientHttpClient` (mTLS, circuit breaker, retry/rate-limit, single-flight & distributed OAuth2) and XXE-safe `SoapMtlsClient`
* `platform/olap` (`olap`) — Cloud-agnostic OLAP ArrowStream client port (`OlapClientPort`) and hardened ClickHouse HTTP adapter
* `platform/ui` (`@integrena/ui`) — Shared React 19 + Radix UI + Tailwind v4 UI primitive kit

### Layer 2 — Energy Vertical Solution (`solutions/energy/`)
All utility/energy-specific domain models, persistence, columnar AMI processing, vendor connectors, and Temporal workflows live under `solutions/energy/`:

* `solutions/energy/canonical` (`energy-canonical`, import `energy_canonical`) — 100% pure IEC 62056-61 (OBIS) + IEC 61968-9 (CIM) domain models, disconnect eligibility/window rules, prefix IDs (`ig_*`), zero third-party dependencies
* `solutions/energy/store` (`energy-store`, import `energy_store`) — Energy Utility Cell SQLAlchemy 2.0 ORM models, explicit dot-notation Data Mappers, and PostgreSQL 16 repositories implementing `energy_canonical` ports
* `solutions/energy/ami` (`energy-ami`, import `energy_ami`) — 100% source- and sink-agnostic Polars/PyArrow columnar Pre-VEE engine, DST 23h/25h normalization, Quarantine-and-Continue pipelines, micro-batch coalescer, and hexagonal AMI ports (depends only on `seedwork`, `storage.ports`, `storage.codecs`, `energy_canonical`)
* `solutions/energy/connectors` (`energy-connectors`, import `energy_connectors`) — Concrete vendor HES streaming parsers (Landis+Gyr, Itron, ZONOS, Siemens, canonical generic), swappable Silver sinks & query adapters (Parquet, Apache Iceberg REST, ClickHouse ArrowStream injected with `platform/olap` at Composition Root, Composite, DuckDB), discovery adapters, and utility enterprise protocol adapters (Oracle MDM, Itron IEE, SAP IS-U, OMS)
* `solutions/energy/workflows` (`energy-workflows`, import `energy_workflows`) — Worker-only Temporal workflows, deterministic contracts, activities, and entity ingestors (strictly forbidden in `apps/api` and `docker/Dockerfile.api`)

### Deployable Applications, Migrations, Simulators & Container Packaging
* `apps/api` (`api`) — Pure HTTP FastAPI Operations Cockpit API (Composition Root, OIDC + 4-Layer Local PDP; zero background loops, zero `energy_workflows`, zero `pubsub`)
* `apps/worker` (`worker`) — Dedicated Temporal workload-tier workers (`critical`, `default`, `batch`, per-connection egress) and generic Pub/Sub stream bridge runner
* `apps/web` (`@integrena/web`) — React 19 + TypeScript + TanStack Operations Cockpit UI
* `migrations/` — Repo-root Utility Cell Alembic Composition Root (`migrations/alembic.ini`, `migrations/versions/0001_initial_utility_cell_schema.py`)
* `simulators/` — Landis, Itron, ZONOS, Siemens, CIS/GIS/EAM/MDM/SAP/OMS & 500K-event Outage Burst simulators (strictly excluded from production Docker images)
* `docker/` — Local Utility Cell (`docker-compose.local.yml`) and multi-stage OCI Dockerfiles (`Dockerfile.runtime`, `Dockerfile.api`, `Dockerfile.web`)

## Quick Start (Local Utility Cell)
```bash
pnpm install
pnpm setup
pnpm infra:up             # starts Core infra (Transactional + High-Volume HES->MDM), migrates & Day-0 platform config (0 business rows)
pnpm infra:up:analytics   # Core + Polaris (Apache Iceberg) + ClickHouse (Analytics)
pnpm infra:up:obs         # Core + OpenObserve + OTel Collector (Optional OTLP debugging)
pnpm dev                  # preflight + starts API, Worker, Simulators & Cockpit UI via Turborepo
pnpm db:seed              # optional: load demo connections & sample utility records
```

Useful local commands:
```bash
pnpm status          # live UP/DOWN status of all infra & dev app ports
pnpm infra:restart   # cleanly restart Docker infra containers (keeps volumes)
pnpm bootstrap       # clean-slate wipe of Docker volumes + fresh Day-0 infra:up (0 business rows)
pnpm db:seed         # optional: populate demo connections & sample utility records
pnpm ui              # start Cockpit Web UI only
pnpm debug:temporal  # optional local Temporal Web UI on http://localhost:8233
pnpm infra:down      # stop all local Docker containers
pnpm check           # run full Python + TypeScript quality gates
```
