# Integrena Core (`integrena-core`)

**Cloud-Agnostic, Single-Tenant-by-Infrastructure Integration Platform & Energy Solution**

Integrena Core is the versioned application engine powering enterprise and utility integrations across **AWS, Microsoft Azure, GCP, Private Cloud, and Air-Gapped On-Premises Data Centers** with zero cloud-vendor SDK lock-in.

## Architecture Documentation
See the complete architecture suite in [docs/00_master_architecture_plan.md](./docs/00_master_architecture_plan.md).

## Workspace Layout (Strict 3-Root Capability Architecture)

### Root 1 — `core/platform/` (Industry-Agnostic Platform Engine)
Every directory under `core/platform/` owns **one industry-agnostic capability** (named strictly by what it does, with zero vertical/industry imports):

* `core/platform/seedwork` (`seedwork`) — Pure DDD primitives (`Result[T, E]`, `DomainError` taxonomy, `AggregateRoot`, `DomainEvent`, deeply-frozen JSON types, prefix IDs, shared UTC/SHA-256 validators)
* `core/platform/config` (`config`) — Typed environment & YAML configuration settings
* `core/platform/observability` (`observability`) — OpenTelemetry traces/metrics + `structlog` structured logging & secret scrubbing
* `core/platform/secret_store` (`secret-store`) — `SecretProviderPort` + Kubernetes ESO `..data` symlink-safe mounted secrets provider
* `core/platform/security` (`security`) — AES-GCM token cipher, SSRF IP/DNS guard, XML secret scrubbing, and webhook signature verification
* `core/platform/authz` (`authz`) — 4-Layer Local PDP authorization engine (fail-closed OIDC JWKS, L1 cache, capability evaluation)
* `core/platform/database` (`database`) — Domain-agnostic SQLAlchemy 2.0 async engine, `DeclarativeBase`, `SessionProviderPort` / `DatabaseProvider`, Unit of Work, `run_db_read`/`run_db_write_result` session runners, `COPY` bulk ingestor, and DB error interceptors
* `core/platform/pubsub` (`pubsub`) — Cloud-agnostic Kafka/Redpanda Pub/Sub ports, stream trigger registry, and memory/Kafka adapters
* `core/platform/temporal` (`temporal`) — Domain-agnostic Temporal runtime, sandbox-pure `@workflow_tier` / `@activity_tier` registry, startup discovery, schedules, inspector, and Replayer
* `core/platform/strace` (`strace`) — Unified trace event ORM/lineage model, multi-stage aggregation, and chunked retention sweeper
* `core/platform/replay` (`replay`) — 4-stage audited surgical replay coordinator, `ReplayLedgerRecord` ORM, and PostgreSQL repository
* `core/platform/notification` (`notification`) — 3-stage industry-agnostic notification engine (preferences, templates, routes, deliveries, Temporal dispatch workflows)
* `core/platform/audit` (`audit`) — Immutable operator audit log (`audit_log`) and inbound raw event audit (`raw_event_audit`)
* `core/platform/connections` (`connections`) — External endpoint registry (`connections`), sync entity configs, sync runs, distributed OAuth2 token store, and `PipelineGraphSpec`
* `core/platform/delivery_ledger` (`delivery-ledger`) — Two-phase crash-safe idempotent outbound delivery ledger (`delivery_ledger`) and `TwoPhaseDeliveryExecutor`
* `core/platform/entity_map` (`entity-map`) — Global Entity Map (`global_entity_map`) cross-system canonical/external identity mapping
* `core/platform/webhooks` (`webhooks`) — Unified inbound webhook endpoint registry, event routing, and discriminator resolution
* `core/platform/policies` (`policies`) — Platform policy registry & enforcement contracts
* `core/platform/runtime` (`runtime`) — Container-split module discovery & lifecycle (`runtime.loader`, `runtime.manifest`, `runtime.catalog`, `runtime.api`, `runtime.worker`, `runtime.migrate`)
* `core/platform/http_api` (`http-api`) — Shared FastAPI host contracts, auth dependencies, and error mapping
* `core/platform/storage` (`storage`) — Pure `ObjectStoragePort`, decompression-bomb-safe PyArrow `StorageCodec`, `ClaimCheckRouter`, and cloud-agnostic `storage.adapters` (`ObstoreObjectStorage`, `FileSystemObjectStorage`)
* `core/platform/sftp` (`sftp`) — Hardened `SftpTransferPort` and atomic temp-upload + rename `SftpOutboundClient`
* `core/platform/http_client` (`http-client`) — Hardened IP-pinned SSRF `ResilientHttpClient` (mTLS, circuit breaker, retry/rate-limit, single-flight & distributed OAuth2) and XXE-safe `SoapMtlsClient`
* `core/platform/olap` (`olap`) — Cloud-agnostic OLAP ArrowStream client port (`OlapClientPort`) and hardened ClickHouse HTTP adapter
* `core/platform/ui` (`@integrena/ui`) — Shared React 19 + Radix UI + Tailwind v4 UI primitive kit

### Root 2 — `core/connectors/` & `solutions/energy/`
* `core/connectors/` (`connectors`) — Common multi-protocol 16-connector catalog (manifest registry, runtime client registry, REST/SOAP dispatch, streaming HES parsers) shared across platform & solutions
* `solutions/energy/` (`energy`) — Single consolidated Energy vertical module (`entities/` + Alembic `energy_0001` migrations, `normalizers/`, `logic/` VEE & eligibility rules, `workflows/` Temporal workflows/activities/gateways, isolated `api/` extensions, `manifest.py`, `catalog.py`) with 0-byte empty parent `__init__.py` sandboxes

### Deployable Services, Migrations, Simulators & Packaging (`core/services/`)
* `core/services/api` (`api`) — Pure HTTP FastAPI API (Composition Root, OIDC + 4-Layer Local PDP; zero background loops, zero `energy.workflows`, zero `pubsub`)
* `core/services/worker` (`worker`) — Dedicated Temporal workload-tier workers (`critical`, `default`, `batch`, per-connection egress) and generic Pub/Sub stream bridge runner
* `apps/web` (`@integrena/web`) — React 19 + TypeScript + TanStack Operations Cockpit UI
* `migrations/` — Repo-root Alembic Composition Root (`migrations/alembic.ini` with `platform_0001` + `solutions/energy/.../migrations/` `energy_0001`)
* `simulators/` — Landis, Itron, ZONOS, Siemens, CIS/GIS/EAM/MDM/SAP/OMS & 500K-event Outage Burst simulators (strictly excluded from production Docker images)
* `docker/` — Local compose (`docker-compose.local.yml`) and multi-stage OCI Dockerfiles (`Dockerfile.runtime`, `Dockerfile.api`, `Dockerfile.web`)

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
