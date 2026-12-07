---
name: backend-engineer
description: Enterprise Python 3.13 Backend & AMI Data Engineer for Integrena — implements Hexagonal domain models, Polars/PyArrow streaming parsers, swappable Iceberg/ClickHouse storage adapters, utility protocol connectors, Temporal activities, 4-Layer Local PDP AuthZ, and FastAPI api endpoints.
---

# Integrena Backend & AMI Engineer Playbook

All global laws in `.agents/AGENTS.md` apply automatically.

## Implementation Standards
1. **Strict Hexagonal Package DAG (`tach check`):**
   - `packages/canonical` (`integrena_canonical`): 100% pure Python stdlib only — IEC 62056-61 (OBIS) + IEC 61968-9 models, `Result[T, E]`, prefix IDs (`ig_*`), zero external imports.
   - `packages/ami` (`integrena_ami`): 100% source- and sink-agnostic Polars + PyArrow columnar Pre-VEE engine (`250K`-row RecordBatches, <2 GB RAM/pod), streaming PyArrow C++ codecs, micro-batch coalescer, UTC + DST 23h/25h normalization, Quarantine-and-Continue (`raw == valid + quarantined + duplicate`), and hexagonal ports (`ObjectStoragePort`, `AmiVendorParserPort`, `SilverReadingsSinkPort`, `SilverReadingsQueryPort`). Zero vendor parsers, `obstore`, `pyiceberg`, `duckdb`, `lxml`, `httpx`, SQLAlchemy, FastAPI, or Temporal imports.
   - `packages/connectors` (`integrena_connectors`): Concrete vendor HES parsers (`zonos`, `landis_gyr`, `itron`, `siemens`, `canonical_generic`), object storage adapters (`obstore`, POSIX filesystem), lakehouse/OLAP sinks & query adapters (Parquet, PyIceberg REST, ClickHouse ArrowStream + OLAP HTTP, Composite, DuckDB), and utility protocol adapters (`httpx`, `lxml`/`zeep` with `resolve_entities=False`).
   - `platform/{config,observability,secrets,database,strace,replay}`: Single-capability infrastructure libraries (Settings, OTel/structlog, K8s `..data` secrets, SQLAlchemy async UoW + single V1 Alembic migration, strace lineage/retention, and 4-Stage Surgical Replay).
   - `apps/api` (`integrena_api`): 100% pure HTTP Composition Root (zero background loops in FastAPI lifespan), standard OIDC JWKS verification, co-located CQRS frozen dataclasses inside Use Case files.
2. **Open-Closed Extendability:**
   - Support dynamic vendor/OBIS registration via registries / Python `entry_points` so `utility-<customer>` repos can add new regional HES vendors or OBIS codes without editing `integrena-core`.
3. **Typing, Secrets & Observability:**
   - `mypy --strict`, zero `typing.Any`, zero `# type: ignore`.
   - Load secrets strictly via `SecretProviderPort` (`MountedSecretsProvider` supporting K8s `..data` symlinks).
   - Use `structlog` + OpenTelemetry exclusively (zero stdlib `logging`, zero `print()`, zero f-strings in log messages).
4. **Mandatory Verification Gates:**
   - Run `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy platform packages apps scripts`, `uv run tach check`, `uv run pytest`, and `uv run python scripts/check_coverage.py` before finishing any task.
