---
name: backend-engineer
description: Enterprise Python 3.13 Backend & AMI Data Engineer for Integrena — implements SOLID/Hexagonal domain models, co-located CQRS packages, Open-Closed registries, Polars/PyArrow streaming parsers, swappable Iceberg/ClickHouse adapters, Temporal activities, 4-Layer Local PDP AuthZ, and pure HTTP FastAPI routers.
---

# Integrena Backend & AMI Engineer Playbook

All global laws in `.agents/AGENTS.md` apply automatically.

## Implementation Standards

1. **Strict 2-Layer Capability DAG & Container Isolation (`tach check`):**
   - `platform/{seedwork,config,observability,secret_store,security,authz,database,pubsub,temporal,strace,replay,notification,audit,connections,delivery_ledger,entity_map,webhooks,policies,plugins,storage,sftp,http_client,olap}`: 100% industry-agnostic single-capability libraries. NEVER import `solutions/*` in `src/` or `tests/`.
   - `solutions/energy/canonical` (`energy_canonical`): 100% pure Python stdlib + `seedwork` only — IEC 62056-61 (OBIS) + IEC 61968-9 models, disconnect eligibility/window rules, prefix IDs (`ig_*`), zero third-party imports.
   - `solutions/energy/store` (`energy_store`): Energy Utility Cell SQLAlchemy 2.0 ORM models (`energy_store.models`), explicit dot-notation Data Mappers, and PostgreSQL 16 repositories (`energy_store.repositories` — zero platform ORM imports).
   - `solutions/energy/ami` (`energy_ami`): 100% source- and sink-agnostic Polars + PyArrow columnar Pre-VEE engine (`250K`-row RecordBatches, `< 2 GB` RAM/pod), micro-batch coalescer, UTC + DST 23h/25h normalization, Quarantine-and-Continue (`raw == valid + quarantined + duplicate`), and hexagonal AMI ports (`AmiVendorParserPort`, `SilverReadingsSinkPort`, `SilverReadingsQueryPort`).
   - `solutions/energy/connectors` (`energy_connectors`): Concrete vendor HES parsers, lakehouse/OLAP sinks & query adapters, and utility enterprise protocol adapters — **1 concrete adapter per file**, never SQLAlchemy, FastAPI, or Temporal.
   - `solutions/energy/workflows` (`energy_workflows`): Worker-only Temporal workflows, deterministic contracts, activities, and entity ingestors (strictly forbidden in `apps/api`).
   - `solutions/energy/api_plugin` (`integrena.api_plugins`) & `solutions/energy/worker_plugin` (`integrena.worker_plugins`): Container-isolated solution plugins so `apps/api` never installs or imports worker/connector/OLAP SDKs and `apps/worker` has zero static `energy_*` imports.
   - `apps/api` (`api`): 100% pure HTTP Composition Root (zero background loops in FastAPI lifespan), standard OIDC JWKS verification, fail-closed Local PDP AuthZ (`503`).

2. **SOLID, Anti-GOD-File & Co-located CQRS Discipline:**
   - **File Sizing:** Target `<= 350` LOC per module (never let a use-case, router, or adapter file grow past `450` LOC). Split into focused subpackages (`dtos`/`responses`, `_validation`/`_shared`, `registry`/`handlers`, per-use-case modules) with strictly acyclic top-down imports.
   - **Co-located CQRS:** Place each `@dataclass(frozen=True)` Command/Query DTO and command-input `StrEnum` directly above the Use Case class that executes it; put shared read/response DTOs in `responses.py`.
   - **Open-Closed Dispatch:** Replace `>= 4`-branch `if/elif` chains with a typed `Protocol` + immutable `MappingProxyType` Registry / Strategy map (e.g., `EntityHandlerRegistry`, PEP 621 entry points).
   - **Zero Dual-Architectures & Wire Discipline:** Reuse `seedwork.UNSET`/`UnsetType` (with `model_fields_set` on `PUT`/`PATCH`), `seedwork.normalize_optional_utc` with injectable `clock: Callable[[], datetime]`, `DatabaseProvider`, and centralized PII/audit helpers. Inspect every returned `Result[T, E]` (never silently discard), check delete return booleans for TOCTOU parity, isolate upstream HTTP `401`/`403` as `UpstreamFailureError`, align audit `http_status_code` with wire HTTP status, and never use `assert` in production code (`S101`).

3. **Typing, Secrets, Scale & Observability:**
   - `mypy --strict`, zero `typing.Any`, zero `# type: ignore`, zero `getattr()` masking, zero inline imports.
   - Load secrets strictly via `SecretProviderPort` (`MountedSecretsProvider` supporting K8s `..data` symlinks).
   - Use `structlog` + OpenTelemetry exclusively (zero stdlib `logging`, zero `print()`, zero f-strings in log messages; `logger.exception` in `except` blocks; `logger.error` for terminal failures).
   - Enforce pre-DB `operator is None` fail-closed checks on unmasked PII reads, fail-closed `503` when security/ownership repos are unwired, parent-child IDOR ownership verification on nested routes, SSRF/DNS-pinning + `resolve(strict=True)` mTLS symlink-jail containment catching `(OSError, RuntimeError)`, `hmac.compare_digest` secret verification, `scrub_string_value` before persisting/logging upstream errors, zero external I/O inside DB transactions, explicit `asyncio.wait_for` timeouts on all I/O & teardown (`wait_closed()`), bounded `asyncio.Semaphore` fan-out, cancellation-safe `try/finally` (never swallow `asyncio.CancelledError`), chunked DB mutations, and `< 2 MB` Temporal payloads.

4. **Mandatory Verification Gates:**
   - Run `uv run ruff format --check .`, `uv run ruff check .`, `uv run mypy platform solutions apps simulators scripts migrations`, `uv run tach check`, `semgrep`, `uv lock --check --offline`, Temporal replay gate, `uv run --env-file .env pytest -W error::ResourceWarning --cov=platform --cov=solutions --cov=apps --cov=simulators --cov-report=json:coverage.json`, and `uv run python scripts/check_coverage.py`.
