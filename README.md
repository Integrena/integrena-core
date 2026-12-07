# Integrena Core (`integrena-core`)

**Cloud-Agnostic, Single-Tenant-by-Infrastructure Energy & AMI Integration Platform**

Integrena Core is the versioned application engine powering utility integrations across **AWS, Microsoft Azure, GCP, Private Cloud, and Air-Gapped On-Premises Data Centers** with zero cloud-vendor SDK lock-in.

## Architecture Documentation
See the complete 12-document architecture suite in [docs/00_master_architecture_plan.md](./docs/00_master_architecture_plan.md).

## Workspace Layout
* `packages/integrena-canonical` — Pure IEC 62056-61 (OBIS) + IEC 61968-9 (CIM) domain models (`Result[T, E]`, zero external dependencies)
* `packages/integrena-ami` — Streaming Polars/PyArrow Bronze → Silver columnar engine, DST 23h/25h normalization, Pre-VEE Quarantine, swappable Iceberg REST / ClickHouse sinks, DuckDB read queries
* `packages/integrena-connectors` — Hexagonal utility protocol & vendor adapters (Landis+Gyr, Itron, ZONOS, Siemens, Sensus, Oracle MDM, SAP IS-U, OMS, SFTPGo, SOAP/WS-Security/mTLS, Kafka + Schema Registry, `obstore`)
* `packages/integrena-runtime` — PostgreSQL 16 repositories, SCD-2 Meter-to-HES Asset Directory, Temporal worker bootstrap, Kafka storm micro-batch consumer, 4-Layer Local PDP AuthZ, 4-Stage Surgical Replay, OTel/`structlog`
* `apps/ops-api` — Pure HTTP FastAPI Energy Operations Cockpit API (Standard OIDC + Hierarchical Local PDP)
* `apps/ops-ui` & `packages/ui-kit` — React 19 + TypeScript + TanStack Energy Operations Cockpit UI
* `simulators/` — Landis, Itron, ZONOS, Siemens, MDM/SAP & 500K-event Hurricane Storm simulators
* `docker/` — Local Utility Cell (`docker-compose.local.yml`) and multi-stage OCI Dockerfiles

## Quick Start (Local Utility Cell)
```bash
pnpm install
pnpm setup
pnpm check
pnpm cell:up
```
