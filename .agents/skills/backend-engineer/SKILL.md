---
name: backend-engineer
description: Enterprise Python 3.13 Backend & AMI Data Engineer for Integrena — implements Hexagonal domain models, Polars/PyArrow streaming parsers, swappable Iceberg/ClickHouse storage adapters, utility protocol connectors, Temporal activities, 4-Layer Local PDP AuthZ, and FastAPI api endpoints.
---

# Integrena Backend & AMI Engineer Playbook

All global laws in `.agents/AGENTS.md` apply automatically.

## Implementation Standards
1. **Strict 2-Layer Capability DAG (`tach check`):**
   - `platform/{seedwork,config,observability,secret_store,security,authz,database,pubsub,temporal,strace,replay,notification,audit,connections,delivery_ledger,entity_map,webhooks,storage,sftp,http_client,olap}`: 100% industry-agnostic single-capability libraries (Settings, OTel/structlog, K8s `..data` secrets, AES-GCM/SSRF/HMAC security, 4-Layer Local PDP, SQLAlchemy async UoW + single V1 Alembic migration, Kafka Pub/Sub, Temporal runtime, strace lineage/retention, 4-Stage Surgical Replay, 3-stage Notification engine, Operator & Raw Event Audit, Connections & Sync Runs, Two-Phase Delivery Ledger, Global Entity Map, Webhooks, Object Storage + PyArrow streaming codecs + Claim-Check, SFTP outbound client, Hardened HTTP/OAuth2/mTLS/SOAP client, ClickHouse HTTP/ArrowStream OLAP client). NEVER import `solutions/*`.
   - `solutions/energy/canonical` (`energy_canonical`): 100% pure Python stdlib + `seedwork` only — IEC 62056-61 (OBIS) + IEC 61968-9 models, disconnect eligibility/window rules, prefix IDs (`ig_*`), zero third-party imports.
   - `solutions/energy/store` (`energy_store`): Energy Utility Cell SQLAlchemy 2.0 ORM models, explicit dot-notation Data Mappers, and PostgreSQL 16 repositories.
   - `solutions/energy/ami` (`energy_ami`): 100% source- and sink-agnostic Polars + PyArrow columnar Pre-VEE engine (`250K`-row RecordBatches, <2 GB RAM/pod), micro-batch coalescer, UTC + DST 23h/25h normalization, Quarantine-and-Continue (`raw == valid + quarantined + duplicate`), and hexagonal AMI ports (`AmiVendorParserPort`, `SilverReadingsSinkPort`, `SilverReadingsQueryPort`). Depends ONLY on `seedwork`, `storage.ports`, `storage.codecs`, and `energy_canonical` (zero `storage.adapters`, `obstore`, `pyiceberg`, `duckdb`, `lxml`, `httpx`, `http_client`, `sftp`, `energy_connectors`, SQLAlchemy, FastAPI, or Temporal imports).
   - `solutions/energy/connectors` (`energy_connectors`): Concrete vendor HES parsers (`zonos`, `landis_gyr`, `itron`, `siemens`, `canonical_generic`), discovery adapters, lakehouse/OLAP sinks & query adapters (Parquet, PyIceberg REST, ClickHouse ArrowStream over `ArrowStreamTransportPort`, Composite, DuckDB), and utility enterprise protocol adapters (`oracle_mdm`, `itron_ee`, `sap_isu`, `oms_generic`).
   - `solutions/energy/workflows` (`energy_workflows`): Worker-only Temporal workflows, deterministic contracts, activities, and entity ingestors (strictly forbidden in `apps/api`).
   - `apps/api` (`api`): 100% pure HTTP Composition Root (zero background loops in FastAPI lifespan), standard OIDC JWKS verification, co-located CQRS frozen dataclasses inside Use Case files.
2. **Open-Closed Extendability:**
   - Support dynamic vendor/OBIS registration via registries / Python `entry_points` so `utility-<customer>` repos can add new regional HES vendors or OBIS codes without editing `integrena-core`.
3. **Typing, Secrets & Observability:**
   - `mypy --strict`, zero `typing.Any`, zero `# type: ignore`.
   - Load secrets strictly via `SecretProviderPort` (`MountedSecretsProvider` supporting K8s `..data` symlinks).
   - Use `structlog` + OpenTelemetry exclusively (zero stdlib `logging`, zero `print()`, zero f-strings in log messages).
4. **Mandatory Verification Gates:**
   - Run `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy platform solutions apps simulators scripts migrations`, `uv run tach check`, `uv run pytest`, and `uv run python scripts/check_coverage.py` before finishing any task.
