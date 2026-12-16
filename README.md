# Integrena Core (`integrena-core`)

**Cloud-Agnostic, Single-Tenant-by-Infrastructure Energy & AMI Integration Platform**

Integrena Core is the versioned application engine powering utility integrations across **AWS, Microsoft Azure, GCP, Private Cloud, and Air-Gapped On-Premises Data Centers** with zero cloud-vendor SDK lock-in.

## Architecture Documentation
See the complete 12-document architecture suite in [docs/00_master_architecture_plan.md](./docs/00_master_architecture_plan.md).

## Workspace Layout

### Domain & Integration Packages (`packages/`)
* `packages/canonical` (`canonical`) — 100% pure IEC 62056-61 (OBIS) + IEC 61968-9 (CIM) domain models, prefix IDs (`ig_*`), zero external dependencies
* `packages/energy_store` (`energy-store`) — Energy Utility Cell SQLAlchemy 2.0 ORM models, explicit dot-notation Data Mappers, and 22 PostgreSQL 16 repositories implementing `canonical` ports
* `packages/ami` (`ami`) — 100% source- and sink-agnostic Polars/PyArrow columnar Pre-VEE engine, DST 23h/25h normalization, Quarantine-and-Continue pipelines, native PyArrow C++ streaming codecs, micro-batch coalescer, and hexagonal ports (`ObjectStoragePort`, `AmiVendorParserPort`, `SilverReadingsSinkPort`, `SilverReadingsQueryPort`)
* `packages/connectors` (`connectors`) — Concrete vendor HES streaming parsers (Landis+Gyr, Itron, ZONOS, Siemens, canonical generic), cloud-agnostic object storage adapters (`obstore`, POSIX filesystem), swappable Silver sinks & query adapters (Parquet, Apache Iceberg REST, ClickHouse ArrowStream + OLAP HTTP, Composite, DuckDB), and utility protocol adapters (Oracle MDM, SAP IS-U, OMS, SFTPGo, SOAP/WS-Security/mTLS, Kafka + Schema Registry)
* `packages/ui` (`@integrena/ui`) — Shared React 19 + Radix UI + Tailwind v4 UI primitive kit

### Single-Capability Platform Libraries (`platform/`)
* `platform/seedwork` (`seedwork`) — 100% domain-agnostic DDD primitives (`Result[T, E]`, `DomainError` taxonomy, `AggregateRoot`, `DomainEvent`, deeply-frozen JSON types, prefix IDs)
* `platform/config` (`config`) — Typed Utility Cell environment & YAML configuration settings
* `platform/observability` (`observability`) — OpenTelemetry traces/metrics + `structlog` structured logging & secret scrubbing
* `platform/secret_store` (`secret-store`) — `SecretProviderPort` + Kubernetes ESO `..data` symlink-safe mounted secrets provider
* `platform/database` (`database`) — 100% domain-agnostic SQLAlchemy async engine, `DeclarativeBase`, Unit of Work, `COPY` bulk ingestor, and DB error interceptors
* `platform/temporal` (`temporal`) — Domain-agnostic Temporal runtime, sandbox-pure `@workflow_tier` / `@activity_tier` registry, startup discovery, schedules, and Replayer
* `platform/strace` (`strace`) — Unified trace event ORM/lineage model, multi-stage aggregation, and chunked retention sweeper
* `platform/replay` (`replay`) — Audited replay coordinator, `ReplayLedgerRecord` ORM, and PostgreSQL repository
* `migrations/` — Repo-root Utility Cell Alembic Composition Root (`migrations/alembic.ini`, `migrations/versions/0001_initial_utility_cell_schema.py`)

### Applications, Solutions, Simulators & Container Packaging
* `apps/api` (`api`) — Pure HTTP FastAPI Energy Operations Cockpit API (Composition Root, OIDC + Hierarchical Local PDP)
* `apps/worker` (`worker`) — Dedicated Temporal workload-tier workers (`critical`, `default`, `batch`, per-connection egress) and generic Pub/Sub stream bridge runner
* `apps/web` (`@integrena/web`) — React 19 + TypeScript + TanStack Energy Operations Cockpit UI
* `solutions/energy` (`energy`) — Energy Utility solution workflows, activities, and declarative `@workflow_tier` / `@stream_trigger` registrations
* `simulators/` — Landis, Itron, ZONOS, Siemens, MDM/SAP/OMS & 500K-event Outage Burst simulators
* `docker/` — Local Utility Cell (`docker-compose.local.yml`) and multi-stage OCI Dockerfiles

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
