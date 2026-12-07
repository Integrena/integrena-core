---
name: backend-engineer
description: Enterprise Python 3.13 Backend & AMI Data Engineer for Integrena — implements Hexagonal domain models, Polars/PyArrow streaming parsers, swappable Iceberg/ClickHouse storage adapters, utility protocol connectors, Temporal activities, 4-Layer Local PDP AuthZ, and FastAPI ops-api endpoints.
---

# Integrena Backend & AMI Engineer Playbook

All global laws in `.agents/AGENTS.md` apply automatically.

## Implementation Standards
1. **Strict Hexagonal Package DAG (`tach check`):**
   - `integrena_canonical`: 100% pure Python stdlib only — IEC 62056-61 (OBIS) + IEC 61968-9 models, `Result[T, E]`, prefix IDs (`ig_*`), zero external imports.
   - `integrena_ami`: Streaming Polars + PyArrow (`250K`-row RecordBatches, <2 GB RAM/pod), `obstore` Byte-Range GET, UTC + DST 23h/25h normalization, Quarantine-and-Continue (`raw == valid + quarantined + duplicate`), swappable `SilverReadingsSinkPort` (Iceberg REST / ClickHouse), read-only DuckDB queries. Zero SQLAlchemy/FastAPI/Temporal imports.
   - `integrena_connectors`: Stateless protocol adapters (`httpx`, `lxml`/`zeep` with `resolve_entities=False`, `aiokafka` + Schema Registry, `asyncssh`, `obstore`) + Two-Phase Outbound Delivery Ledger (`delivery_ledger`) + HTTP `429 Retry-After`.
   - `integrena_runtime`: SQLAlchemy async UoW & explicit dot-notation mappers (zero `getattr()` reflection), single V1 Alembic migration, Temporal worker bootstrap & maintenance schedules, Kafka storm micro-batch consumer, 4-Layer Local PDP AuthZ (`ltree` utility hierarchy + fail-closed `503`), and 4-Stage Surgical Replay + Dry-Run Preview Diff.
   - `integrena_ops_api`: 100% pure HTTP serving (zero background loops in FastAPI lifespan), standard OIDC JWKS verification, co-located CQRS frozen dataclasses inside Use Case files.
2. **Open-Closed Extendability:**
   - Support dynamic vendor/OBIS registration via registries / Python `entry_points` so `utility-<customer>` repos can add new regional HES vendors or OBIS codes without editing `integrena-core`.
3. **Typing, Secrets & Observability:**
   - `mypy --strict`, zero `typing.Any`, zero `# type: ignore`.
   - Load secrets strictly via `SecretProviderPort` (`MountedSecretsProvider` supporting K8s `..data` symlinks).
   - Use `structlog` + OpenTelemetry exclusively (zero stdlib `logging`, zero `print()`, zero f-strings in log messages).
4. **Mandatory Verification Gates:**
   - Run `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy packages apps`, `uv run tach check`, and `uv run pytest` before finishing any task.
