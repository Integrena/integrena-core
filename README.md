# Integrena Core (`integrena-core`)

**Cloud-Agnostic, Single-Tenant-by-Infrastructure Energy & AMI Integration Platform**

Integrena Core is the versioned application engine powering utility integrations across **AWS, Microsoft Azure, GCP, Private Cloud, and Air-Gapped On-Premises Data Centers** with zero cloud-vendor SDK lock-in.

## Architecture Documentation
See the complete 12-document architecture suite in [docs/00_master_architecture_plan.md](./docs/00_master_architecture_plan.md).

## Workspace Layout

### Domain & Integration Packages (`packages/`)
* `packages/canonical` (`integrena-canonical`) — 100% pure IEC 62056-61 (OBIS) + IEC 61968-9 (CIM) domain models, `Result[T, E]`, prefix IDs (`ig_*`), zero external dependencies
* `packages/ami` (`integrena-ami`) — 100% source- and sink-agnostic Polars/PyArrow columnar Pre-VEE engine, DST 23h/25h normalization, Quarantine-and-Continue pipelines, native PyArrow C++ streaming codecs, micro-batch coalescer, and hexagonal ports (`ObjectStoragePort`, `AmiVendorParserPort`, `SilverReadingsSinkPort`, `SilverReadingsQueryPort`)
* `packages/connectors` (`integrena-connectors`) — Concrete vendor HES streaming parsers (Landis+Gyr, Itron, ZONOS, Siemens, canonical generic), cloud-agnostic object storage adapters (`obstore`, POSIX filesystem), swappable Silver sinks & query adapters (Parquet, Apache Iceberg REST, ClickHouse ArrowStream + OLAP HTTP, Composite, DuckDB), and utility protocol adapters (Oracle MDM, SAP IS-U, OMS, SFTPGo, SOAP/WS-Security/mTLS, Kafka + Schema Registry)
* `packages/ui` (`@integrena/ui`) — Shared React 19 + Radix UI + Tailwind v4 UI primitive kit

### Single-Capability Platform Libraries (`platform/`)
* `platform/config` (`integrena-config`) — Typed Utility Cell environment & YAML configuration settings
* `platform/observability` (`integrena-observability`) — OpenTelemetry traces/metrics + `structlog` structured logging & secret scrubbing
* `platform/secrets` (`integrena-secrets`) — `SecretProviderPort` + Kubernetes ESO `..data` symlink-safe mounted secrets provider
* `platform/database` (`integrena-database`) — Centralized SQLAlchemy async engine, Unit of Work, explicit dot-notation mappers, PostgreSQL 16 repositories, `COPY` bulk ingestor, and single V1 Alembic migration
* `platform/strace` (`integrena-strace`) — Unified trace event lineage model, multi-stage aggregation, and chunked retention sweeper
* `platform/replay` (`integrena-replay`) — Audited surgical replay coordinator and execution repository

### Applications, Simulators & Container Packaging
* `apps/api` (`integrena-api`) — Pure HTTP FastAPI Energy Operations Cockpit API (Composition Root, OIDC + Hierarchical Local PDP)
* `apps/web` (`@integrena/web`) — React 19 + TypeScript + TanStack Energy Operations Cockpit UI
* `simulators/` — Landis, Itron, ZONOS, Siemens, MDM/SAP & 500K-event Hurricane Storm simulators
* `docker/` — Local Utility Cell (`docker-compose.local.yml`) and multi-stage OCI Dockerfiles

## Quick Start (Local Utility Cell)
```bash
pnpm install
pnpm setup
pnpm check
pnpm cell:up
```
