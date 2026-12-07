# Integrena Core — Architectural Standards (Single Source of Truth)

These laws apply globally to every engineer, agent, PR, and package across `integrena-core`.

1. **Zero Cloud-Vendor SDK Lock-In:** Never import `boto3`, `azure-*`, or `google-cloud-*` inside application packages. Use open wire protocols exclusively: PostgreSQL, Kafka, `obstore` (S3/MinIO/ADLS/GCS), Apache Iceberg REST (Polaris), ClickHouse `ArrowStream`, Temporal gRPC, Standard OIDC JWKS, Mounted K8s ESO/Vault secrets, and OpenTelemetry (OTLP).
2. **Strict Hexagonal Package DAG (`tach check`):**
   - `integrena_canonical`: 100% pure Python domain models (`Result[T, E]`, IEC 62056 OBIS + IEC 61968-9) with ZERO framework, ORM, HTTP, Kafka, Temporal, or storage imports.
   - `integrena_ami` & `integrena_connectors`: Depend ONLY on `integrena_canonical` (never SQLAlchemy, FastAPI, or Temporal).
   - `integrena_runtime`: Assembles persistence, Temporal worker bootstrap, Kafka storm bulkheads, 4-Layer Local PDP AuthZ, and 4-stage Replay.
   - `integrena_ops_api`: Pure HTTP serving only — zero background loops or queue pollers inside FastAPI lifespan.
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
   - Unified Monorepo CLI (`pnpm` + Turborepo — never `npm` or `Makefile`): `pnpm check` (runs `ruff check`, `ruff format --check`, `mypy packages apps`, `tach check`, `pytest`, plus Turborepo `lint`/`typecheck`/`test`).
   - Local Utility Cell: `pnpm cell:up`, `pnpm cell:up:full`, `pnpm cell:down`.
