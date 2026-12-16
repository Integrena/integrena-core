# Integrena Core — Architectural Standards (Single Source of Truth)

These laws apply globally to every engineer, agent, PR, and package across `integrena-core`.

1. **Zero Cloud-Vendor SDK Lock-In:** Never import `boto3`, `azure-*`, or `google-cloud-*` inside application packages. Use open wire protocols exclusively: PostgreSQL, Kafka, `obstore` (S3/RustFS/ADLS/GCS), Apache Iceberg REST (Polaris), ClickHouse `ArrowStream`, Temporal gRPC, Standard OIDC JWKS, Mounted K8s ESO/Vault secrets, and OpenTelemetry (OTLP).
2. **Strict 2-Layer Capability DAG (`tach check` — ZERO `packages/` directory):**
   - **Layer 1 (`platform/*`):** 100% industry-agnostic single-capability packages — one capability per directory named by what it does (`seedwork`, `config`, `observability`, `secret_store`, `security`, `authz`, `database`, `pubsub`, `temporal`, `strace`, `replay`, `notification`, `audit`, `connections`, `delivery_ledger`, `entity_map`, `webhooks`, `storage`, `sftp`, `http_client`, `olap`, `ui`). NEVER create a monolithic `runtime` or `integration` junk drawer, and NEVER import `solutions/*`.
   - **Layer 2 (`solutions/energy/*`):** All Energy vertical packages live together under `solutions/energy/`:
     - `solutions/energy/canonical` (`energy_canonical`): 100% pure Python stdlib + `seedwork` IEC 62056 OBIS + IEC 61968-9 domain models with ZERO framework, ORM, HTTP, Kafka, Temporal, or storage imports.
     - `solutions/energy/store` (`energy_store`): Energy Utility Cell SQLAlchemy 2.0 ORM models, explicit dot-notation Data Mappers, and PostgreSQL 16 repositories.
     - `solutions/energy/ami` (`energy_ami`): 100% source- and sink-agnostic columnar Pre-VEE engine, Arrow schemas, coalescer, and hexagonal AMI ports — depends ONLY on `seedwork`, `storage.ports`, `storage.codecs`, and `energy_canonical` (never `storage.adapters`, `obstore`, `http_client`, `sftp`, `energy_connectors`, SQLAlchemy, FastAPI, or Temporal).
     - `solutions/energy/connectors` (`energy_connectors`): Concrete vendor HES parsers, discovery adapters, OLAP/Iceberg/Parquet/DuckDB Silver sinks, and utility enterprise protocol adapters implementing `energy_canonical`, `energy_ami`, and `platform/*` ports (never SQLAlchemy, FastAPI, or Temporal).
     - `solutions/energy/workflows` (`energy_workflows`): Worker-only Temporal workflows, contracts, activities, and entity ingestors — strictly forbidden in `apps/api` and `docker/Dockerfile.api`.
   - **Deployable Shells (`apps/*`):** `apps/api` (`api`) is a 100% pure HTTP serving Composition Root (zero background loops, zero `pubsub`, zero `energy_workflows`); `apps/worker` (`worker`) runs Temporal workers and Pub/Sub stream bridges; `apps/web` (`@integrena/web`) consumes `platform/ui` (`@integrena/ui`).
3. **Strict Typing & Error Discipline:**
   - `mypy --strict` with zero `# type: ignore` and zero `typing.Any`.
   - Use `Result[T, E]` for expected domain and operational failures; never swallow exceptions with bare `except Exception:`.
   - Co-locate CQRS Command/Query frozen dataclasses inside the Use Case file that handles them.
   - Explicit dot-notation Data Mappers (zero `getattr()` masking or `__dict__` reflection).
4. **Enterprise Observability:**
   - Never use stdlib `import logging` or `print()`. Always use `structlog` + OpenTelemetry structured key-value bindings (never f-strings in log messages).
   - Never log credentials, mTLS private keys, tokens, or customer PII.
5. **Single-Tenant Utility Cell Purity:**
   - Never introduce multi-tenant DB sharding, `config_sync` SSE watches, or dynamic DB-stored user code. Utility customizations live as plain Python Temporal workflows in `utility-<customer>`.
6. **Git Branching & Deployment Flow (All Repos):**
   - `development` is the **default branch**. All `feat/*`, `fix/*`, and `chore/*` branches cut from `development` and merge back into `development` via PR (triggers **Staging** deployment).
   - `main` is the **Production** branch — promoted strictly via PR from `development` → `main` (triggers **Production** deployment / SemVer release).
7. **Mandatory Quality Gates:**
   - Unified Monorepo CLI (`pnpm` + Turborepo — never `npm` or `Makefile`): `pnpm check` (runs `ruff check`, `ruff format --check`, `mypy platform solutions apps simulators scripts migrations`, `tach check`, `pytest`, plus Turborepo `lint`/`typecheck`/`test`).
   - Local Utility Cell: `pnpm infra:up`, `pnpm infra:up:analytics`, `pnpm infra:up:obs`, `pnpm infra:up:full`, `pnpm bootstrap`, `pnpm dev`, `pnpm status`, `pnpm infra:down`.
