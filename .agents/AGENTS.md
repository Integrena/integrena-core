# Integrena Core — Architectural Standards (Single Source of Truth)

These laws apply globally to every engineer, agent, PR, and package across `integrena-core`.

1. **Zero Cloud-Vendor SDK Lock-In:** Never import `boto3`, `azure-*`, or `google-cloud-*` inside application packages. Use open wire protocols exclusively: PostgreSQL, Kafka, `obstore` (S3/MinIO/ADLS/GCS), Apache Iceberg REST (Polaris), ClickHouse `ArrowStream`, Temporal gRPC, Standard OIDC JWKS, Mounted K8s ESO/Vault secrets, and OpenTelemetry (OTLP).
2. **Strict Hexagonal Package DAG (`tach check`):**
   - `platform/*` (`config`, `observability`, `secrets`, `security`, `database`, `strace`, `replay`, and Phase 4 `pubsub`): Domain-agnostic capability packages — 1 capability per package, never a monolithic `runtime` junk drawer.
   - `packages/canonical` (`canonical`): 100% pure Python domain models (`Result[T, E]`, IEC 62056 OBIS + IEC 61968-9) with ZERO framework, ORM, HTTP, Kafka, Temporal, or storage imports.
   - `packages/ami` (`ami`): 100% source- and sink-agnostic columnar Pre-VEE engine, Arrow schemas, codecs, coalescer, and hexagonal ports — depends ONLY on `canonical` (never vendor parsers, storage SDKs, SQLAlchemy, FastAPI, or Temporal).
   - `packages/connectors` (`connectors`): Concrete cloud-agnostic source, storage, OLAP, sink, and query adapters (HES parsers, `obstore`, POSIX, Parquet, Iceberg REST, ClickHouse, DuckDB) implementing `canonical` and `ami` ports (never SQLAlchemy, FastAPI, or Temporal).
   - `apps/api` (`api`): Pure HTTP serving Composition Root — zero background loops or queue pollers inside FastAPI lifespan.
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
   - Unified Monorepo CLI (`pnpm` + Turborepo — never `npm` or `Makefile`): `pnpm check` (runs `ruff check`, `ruff format --check`, `mypy platform packages solutions apps simulators scripts migrations`, `tach check`, `pytest`, plus Turborepo `lint`/`typecheck`/`test`).
   - Local Utility Cell: `pnpm infra:up`, `pnpm infra:up:analytics`, `pnpm infra:up:obs`, `pnpm infra:up:full`, `pnpm bootstrap`, `pnpm dev`, `pnpm status`, `pnpm infra:down`.
