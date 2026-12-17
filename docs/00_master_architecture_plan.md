# Integrena — Gold Standard Energy Integration & AMI Architecture Plan

**Document Status:** Master Architecture Specification (v1.3 — Final `/architect` Certified: Cloud-Agnostic, Swappable, Extendable, Support-First)  
**Target Domain:** Electric, Gas, and Water Utilities (AMI Telemetry, HES ↔ MDM ↔ ERP/SAP IS-U ↔ OMS)  
**Scale Envelope:** 100K – 10M+ Smart Meters | 10M – 1B+ 15-Minute Intervals/Day | 500K Storm Outage Events / 2 Minutes  
**Compliance & Hosting:** Single-Tenant Utility Cells — **AWS | Azure | GCP | Private Cloud | Air-Gapped On-Premises** (NERC CIP / SOC 2 / ISO 27001)

---

## 1. Executive Summary & Architectural Philosophy

**Integrena** is a **Code-First, Single-Tenant-by-Infrastructure Energy Data & Integration Platform** engineered specifically for the physics, regulatory requirements, and operational realities of modern utilities.

Rather than forcing critical utility workloads into a generic, shared multi-tenant click-ops iPaaS, Integrena adopts the proven enterprise vertical architecture:

1. **Versioned Reusable Core Product (`integrena-core`):** 80% of every utility integration — IEC 62056 OBIS + 61968-9 canonical models, high-throughput Polars/PyArrow AMI batch processing, DST/VEE quarantine, HES/MDM/ERP protocol connectors (Landis+Gyr, Itron, ZONOS, Siemens, Sensus, Oracle MDM, SAP IS-U), Temporal worker runtime, and a world-class **Energy Operations Cockpit UI**. **Zero cloud-vendor SDK lock-in.**
2. **Cloud-Agnostic Infrastructure Blueprint Repo (`integrena-infra`):** Universal **Kubernetes Helm Chart (`integrena-cell`)** running identically on AWS EKS, Azure AKS, OpenShift, and Air-Gapped On-Prem Data Centers, paired with thin provider bootstraps (`providers/{aws,azure,gcp,onprem}/`) and an offline air-gap bundle toolkit.
3. **Thin Single-Tenant Customer Delivery Repo (`utility-<customer>`):** The unique 20% per utility — plain Python Temporal workflows, custom SAP Z-table/business mappings, Helm values (`dev`/`qa`/`uat`/`prod`), and thin provider infra deploying into **1 dedicated isolated Utility Cell** (managed cloud, BYOC, or utility's own private data center).
4. **Operations-First UI (Zero Flow-Authoring Compromise):** Integrations are authored, unit-tested, PR-reviewed, and promoted in **Git + CI/CD**. The Web UI (`web`) is a purpose-built **Energy Operations & Audit Cockpit** (<2s Global Search, Live Visual Pipeline, HES Slice Progress, Meter Lineage, Quarantine/VEE Workbench, 4-Stage Surgical Replay + Preview Diff, Certificate Health).

---

## 2. Document Suite Index

Every core subsystem is specified in its own self-contained architecture document:

| Doc # | Document | Scope |
| :--- | :--- | :--- |
| **00** | **[00_master_architecture_plan.md](./00_master_architecture_plan.md)** *(this file)* | Vision, system topology, traffic bulkheads, no-compromise tech stack, ADRs, and master rollout plan |
| **01** | **[01_repo_topology_and_packaging.md](./01_repo_topology_and_packaging.md)** | `2 + N` repository structure, Python/TS package DAG, `tach` boundaries, SemVer publishing & local dev |
| **02** | **[02_canonical_domain_and_medallion_data_architecture.md](./02_canonical_domain_and_medallion_data_architecture.md)** | IEC 61968-9 canonical domain models, Bronze/Silver/Gold Medallion storage, Meter-to-HES Registry & PostgreSQL schema |
| **03** | **[03_ami_columnar_engine_and_vee_quarantine.md](./03_ami_columnar_engine_and_vee_quarantine.md)** | Polars/DuckDB streaming AMI engine, CMEP/MultiSpeak XML parsing, UTC/DST 23h–25h handling & Quarantine-and-Continue |
| **04** | **[04_temporal_orchestration_and_kafka_bulkheads.md](./04_temporal_orchestration_and_kafka_bulkheads.md)** | Temporal durable workflows, Kafka storm bulkheads, per-HES rate limiting & plain Python reference flows |
| **05** | **[05_connectors_and_utility_protocols.md](./05_connectors_and_utility_protocols.md)** | Hexagonal connector ports, AWS Transfer SFTP, SOAP/WS-Security/mTLS, Kafka/S3 claim-check & Outbound Delivery Ledger |
| **06** | **[06_energy_operations_cockpit_and_api.md](./06_energy_operations_cockpit_and_api.md)** | FastAPI `api`, React 19 `web` screens, Slice Tracker, Meter Lineage, Quarantine Workbench & Entra ID RBAC |
| **07** | **[07_infrastructure_security_and_utility_cells.md](./07_infrastructure_security_and_utility_cells.md)** | Single-Tenant Utility Cell K8s/Helm design, NERC CIP network/encryption/DR, OTel observability & T-shirt sizing |
| **08** | **[08_testing_simulation_and_scale_verification.md](./08_testing_simulation_and_scale_verification.md)** | 5-layer test pyramid, Temporal time-skipping tests, HES/MDM simulators & 10M-meter storm chaos benchmarks |
| **09** | **[09_transactional_sync_support_and_reuse_map.md](./09_transactional_sync_support_and_reuse_map.md)** | Transactional app-to-app sync (CIS/ERP/Work Orders), <2s Support Search, S3 Byte-Range raw viewer, 4-stage Replay + Preview Diff & `soopa_mono` code reuse map |
| **10** | **[10_detailed_repo_and_directory_structure.md](./10_detailed_repo_and_directory_structure.md)** | Complete file-by-file directory blueprint for `integrena-core`, `integrena-infra`, `utility-<customer>`, `utility-reference-sandbox`, and CI anti-entropy rules |
| **11** | **[11_cloud_agnostic_and_onprem_deployment_architecture.md](./11_cloud_agnostic_and_onprem_deployment_architecture.md)** | Zero-cloud-lock-in Open Wire Protocol stack (Kubernetes/Helm, S3/MinIO, Polaris Iceberg REST, SFTPGo, ESO/Vault, Keycloak) & Air-Gapped On-Prem deployment |

---

## 3. End-to-End Single-Tenant Utility Cell Topology

```mermaid
flowchart LR
    subgraph External["Utility Ecosystem (PrivateLink / VPN / Direct Connect)"]
        HES["Head-End Systems<br/>Landis+Gyr | Itron | Siemens | ZONOS | Sensus"]
        MDM["MDM / Billing / ERP<br/>Oracle MDM | SAP IS-U | Itron EE"]
        OMS["OMS / Grid Ops<br/>Outage Management & Portal"]
    end

    subgraph Ingress["Layer 1: Shock-Absorber Ingress & Bulkhead Bus"]
        SFTP["SFTPGo (K8s -> S3/MinIO)<br/>(or AWS Transfer on AWS)"]
        API["FastAPI Ingress &<br/>SOAP/Webhook Gateway"]
        KAFKA["Apache Kafka Protocol<br/>(Redpanda / Strimzi / MSK / Event Hubs)<br/>storm.outages | ami.intervals | commands"]
    end

    subgraph Storage["Layer 2: Medallion Data Store (Cloud-Agnostic Open Protocols)"]
        BRONZE["Object Storage Bronze (WORM)<br/>S3 / MinIO / ADLS + sha256"]
        SILVER["Silver (Apache Iceberg REST / Polaris)<br/>IEC 62056 OBIS + 61968-9 + Quarantine"]
        GOLD["Gold / Hot Serving (Optional)<br/>Iceberg Rollups or ClickHouse"]
        PG["PostgreSQL 16 (CloudNativePG / RDS / PG Flex)<br/>SCD-2 Meter-to-HES Asset Registry<br/>Batch Manifests & Delivery Ledger<br/>Outage State & Trace Lineage"]
    end

    subgraph Compute["Layer 3: Durable Execution & Bulkhead Workers"]
        TEMP["Temporal Server<br/>(MDM Fan-Out, Escalation Sweeps)"]
        W_STORM["Storm Outage Workers<br/>Micro-Batch PG + OMS (<1s SLA)"]
        W_AMI["AMI Columnar Workers<br/>Polars + Arrow (Streaming S3 -> Iceberg)"]
        W_CMD["Command & ERP Workers<br/>Per-HES Queues + 429 Backoff"]
    end

    subgraph Ops["Layer 4: Operations & Observability"]
        OPS_UI["Energy Ops Cockpit<br/>(React 19 + FastAPI + Entra ID SSO)"]
        OTEL["OpenTelemetry (OTLP) -> OpenObserve /<br/>Utility SIEM (Datadog / Splunk)"]
    end

    HES --> SFTP --> BRONZE
    HES --> API --> KAFKA
    MDM --> API
    SFTP -.->|"S3 ObjectCreated Event"| TEMP
    KAFKA --> W_STORM
    KAFKA --> W_CMD
    TEMP --> W_AMI
    TEMP --> W_CMD
    TEMP --> W_STORM
    BRONZE --> W_AMI --> SILVER
    SILVER --> GOLD
    W_AMI --> PG
    W_CMD <--> PG
    W_STORM <--> PG
    W_CMD -->|"REST / SOAP / mTLS"| HES
    W_CMD -->|"Kafka / S3 Claim-Check / SOAP"| MDM
    W_STORM -->|"Ultra-Low Latency Alert"| OMS
    OPS_UI <--> PG
    OPS_UI <--> TEMP
    OPS_UI <--> SILVER
    Compute -.-> OTEL
```

---

## 4. The 3 Distinct Energy Traffic Physics (Bulkhead Law)

Every architectural choice in Integrena starts from the **three physically incompatible traffic patterns** inside a utility:

| Traffic Lane | Examples | Scale & SLA | Compute & Transport |
| :--- | :--- | :--- | :--- |
| **Lane 1: Bulk AMI Telemetry** | 15-min kWh/kVAh/voltage load profiles, daily/monthly OBIS billing profiles, 90-day backfills | **100M–1B rows/day**; 100 MB–2 GB vendor files; minute-scale SLA | AWS Transfer SFTP → S3 Bronze → Temporal Activity (Polars + PyArrow) → **S3 Apache Iceberg Silver** (+ optional ClickHouse Gold) → Kafka / S3 Claim-Check |
| **Lane 2: Real-Time Storm Events** | *"Last Gasp"* power outages, power restores, tamper alerts, momentary interruptions | Normal trickle → **500K events / 2 min storm burst**; **<5 sec SLA** | Dedicated Kafka topic (`energy.outages.realtime`) → Dedicated Storm Worker micro-batching directly to Postgres + OMS (**zero per-meter Temporal start in storm hot path**); Transformer/Feeder grouping + scheduled escalation sweep |
| **Lane 3: Master Data & Commands** | Meter installs/swaps, service point sync, MDM multi-HES extract requests, remote disconnect/reconnect | Low–medium volume; **strict ordering, idempotency, hours-long async lifecycles** | PostgreSQL Authoritative Registry (`meter_assets`) + Temporal Scatter-Gather Workflows + Per-HES rate-limited task queues |

> **Non-Negotiable Bulkhead Invariant:** Storm outage workers (`storm-outage-worker`) and AMI columnar workers (`ami-bulk-worker`) MUST run on **separate Kubernetes Deployments with zero-trust `NetworkPolicy` isolation, separate Kafka topics, and separate Temporal Task Queues**. A 500M-row historical billing backfill must **never** add latency to a hurricane Last-Gasp outage alert.

---

## 5. No-Compromise Tech Stack Summary

| Capability | Selected Technology | Key Responsibility |
| :--- | :--- | :--- |
| **Primary Language** | Python 3.13+ (`uv`, `mypy --strict`, `ruff`, `tach`) | Core packages, connectors, Temporal workflows, FastAPI APIs, utility customer repos |
| **Columnar AMI Compute** | **Polars + PyArrow** (Bronze→Silver) + **DuckDB** (Read-Only Ops/Quarantine Queries) | Zero-OOM vectorized streaming parsing, UTC/DST 23h–25h & DLMS/OBIS normalization, Pre-VEE Quarantine; zero Spark cold-start tax |
| **Durable Orchestration** | Temporal (self-hosted on Postgres per utility cell) | Multi-day MDM ↔ Multi-HES scatter-gather (per-HES Child Workflows), async signals, escalation sweeps, live progress queries, replay UI |
| **Event Streaming** | **Apache Kafka Wire Protocol** (Strimzi / Redpanda / MSK / Event Hubs) + **Schema Registry** | Storm burst absorption, per-meter ordered streaming (`key=meter_serial`), schema compatibility checks, zero cloud lock-in |
| **Object & Lakehouse Storage** | **S3-Compatible Object Storage (S3 / RustFS / ADLS) + Apache Iceberg REST Catalog (Polaris / Lakekeeper)** *(swappable/extendable to ClickHouse)* | Bronze WORM raw files, ACID Silver canonical & revision-aware Iceberg tables, Quarantine Parquet, >10 MB claim-check, optional ClickHouse hot serving |
| **Operational Database** | **PostgreSQL 16+** (CloudNativePG on K8s / RDS / Azure PG Flexible) | SCD-2 Meter-to-HES Asset Registry, Batch Manifests, Extraction Slice state, Outbound Delivery Ledger, Canonical Meter Events |
| **Inbound SFTP Ingress** | **SFTPGo (OSS on K8s → S3/RustFS)** *(or optional AWS Transfer Family)* | Cloud-agnostic & air-gap friendly HES/MDM SFTP file drop straight to Bronze object storage |
| **HTTP / SOAP / mTLS** | `httpx` + `lxml` + `zeep` | MultiSpeak SOAP 1.1/1.2, WS-Security, mTLS, REST/OAuth2 with circuit breakers |
| **Ops Cockpit UI & API** | FastAPI + React 19 + TypeScript + TanStack + Tailwind v4 | Global <2s Search, Visual Pipeline, Slice Tracker, Meter Lineage, Quarantine Workbench, 4-Stage Replay + Preview Diff |
| **Identity & Secrets** | **OIDC / SAML 2.0** (Entra ID / Okta / On-Prem Keycloak) + **K8s External Secrets Operator** (Vault / OpenBao / AWS SM / Azure KV) | Utility SSO + fail-closed RBAC; zero cloud secret SDK inside application code |
| **Deployment & IaC** | **Universal Kubernetes Helm Chart (`integrena-cell`)** + thin provider bootstraps (`aws`/`azure`/`gcp`/`onprem`) in `integrena-infra` | Runs identically on EKS, AKS, GKE, OpenShift, Rancher RKE2, or Air-Gapped Private Data Centers |
| **Observability** | OpenTelemetry (OTLP-First) + `structlog` | Traces, metrics, structured logs routed via OTel Collector to OpenObserve (default) or utility's Datadog/Splunk/SIEM |

---

## 6. Core Architectural Decision Records (ADRs)

| ADR | Decision | Rejected Alternative | Rationale |
| :--- | :--- | :--- | :--- |
| **ADR-001** | **Single-Tenant Utility Cells** (1 Utility = 1 AWS Account/VPC) | Shared multi-tenant SaaS DB & shared workers | Electric utilities are Critical Infrastructure (NERC CIP). Single-tenant cells eliminate cross-tenant breach & noisy-neighbor risks, enable independent peak-season upgrade freezes, and support BYOC natively. |
| **ADR-002** | **`2 + N` Repo Topology** (`integrena-core` + `integrena-infra` + 1 thin repo per utility) | Mixing IaC into app repo or storing all utility customer code in one monorepo | Isolates Cloud Security IaC (`integrena-infra`) for BYOC audits, prevents cross-customer IP/fixture leaks, supports legal source escrow, and decouples customer release cadences. |
| **ADR-003** | **Plain Python Flows in Git** (No dynamic DB-driven Stitches or Web IDE) | UI Blueprints, `stitch_connection_bindings`, DB-stored Python | Single-tenant utility projects need Git diffs, CI unit tests for DST/VEE, PR reviews, and CAB promotion (`dev → qa → prod`). Eliminates sandbox RCE risk and iPaaS ceremony completely. |
| **ADR-004** | **Temporal** for Durable Orchestration | Celery (Redis/RabbitMQ) or custom Postgres job queue | Celery chords deadlock on long async callbacks and lack native signals/timers/history. Temporal gives plain-Python durable scatter-gather, multi-hour async signals, durable timers, live queries, and replay UI out of the box. |
| **ADR-005** | **Apache Kafka** for Storm Events & Interval Streaming | PostgreSQL Pub/Sub | 500K storm Last-Gasp events in 2 minutes causes severe Postgres WAL/lock contention. Kafka absorbs storm spikes effortlessly with strict per-meter partitioning (`meter_id`) and native utility ecosystem alignment. |
| **ADR-006** | **Medallion Storage with Apache Iceberg (Bronze S3 WORM → Silver Iceberg + Quarantine → On-the-Fly Egress / Optional ClickHouse Gold)** | 5-layer duplicate Postgres tables or plain non-ACID S3 Parquet | Saves Canonical (Silver) ONCE with ACID commits, revision upserts, compaction, time-travel audit, and Spark/Snowflake/ClickHouse interoperability via Arrow ports. |
| **ADR-007** | **Hexagonal Swappable Ports for Storage, Bus & Cloud (`SilverReadingsSinkPort`, `EventBusPort`, `ObjectStoragePort`)** | Hardcoding AWS S3/MSK/Iceberg directly inside domain or parsers | Allows swapping or adding **ClickHouse** (native `ArrowStream` ingest for sub-50ms time-series serving), **TimescaleDB**, **Snowflake**, or **Azure BYOC** (ADLS Gen2 + Event Hubs + Key Vault) with zero rewrite of canonical models, parsers, or Temporal workflows. |
| **ADR-008** | **Storm Hot-Path Decoupled from Per-Meter Temporal Workflows** | Starting 500K individual Temporal workflows during a 2-minute storm | Keeps storm alerting <1s via Kafka micro-batching → Postgres bulk upsert + OMS publish; groups outages by Transformer/Feeder and runs scheduled escalation sweeps so Temporal persistence never saturates. |
| **ADR-009** | **100% Cloud-Agnostic Open Protocols + Universal Kubernetes Helm Chart** | Locking runtime to AWS-only services (ECS Fargate, AWS Glue, Transfer Family, Secrets Manager SDK) | Utilities run on AWS, Azure, AND air-gapped on-prem data centers (OpenShift/Bare Metal). Using K8s Helm + S3/MinIO + Polaris Iceberg REST + SFTPGo + ESO/Vault deploys one identical artifact everywhere. |

---

## 7. Master Phased Execution Roadmap

### PR & Deployment Separation Rule (Expand-and-Contract)
* **Stateful Provider Bootstrap (`integrena-infra/providers/{aws,azure,gcp,onprem}`):** Private Network, Kubernetes Cluster, PostgreSQL 16 HA, Kafka/Redpanda + Schema Registry, S3/MinIO WORM Object Storage, KMS/Vault, and External Secrets Operator — always deployed and verified **before** application releases consume new endpoints.
* **Stateless Universal App Chart (`integrena-infra/charts/integrena-cell`):** Temporal Server, Storm/AMI/Command K8s Workers, `api`, `web`, `sftpgo`, `polaris` — deployed identically across AWS, Azure, GCP, and Air-Gapped On-Premises via Cosign-signed OCI digests.

### Phased Delivery Plan

| Phase | Milestone | Concrete Deliverables & Exit Criteria |
| :--- | :--- | :--- |
| **Phase 0** | **Foundation & Local Utility Cell** | Scaffold `integrena-core` (`uv` workspace, `ruff`, `mypy --strict`, `tach`) + `integrena-infra`, `docker compose` local stack (Postgres 16, Temporal, Redpanda, MinIO, Polaris, ClickHouse, OTel LGTM), and `utility-reference-sandbox` CI harness. |
| **Phase 1** | **Canonical Domain, Postgres Schema & Meter-to-HES Registry** | Ship `solutions/energy/canonical` (extensible IEC 62056 OBIS + 61968-9 pure models), single-capability `platform/{seedwork,config,observability,secret_store,security,authz,database,strace,replay,audit,connections,delivery_ledger,entity_map,webhooks}`, `solutions/energy/store`, single V1 Alembic schema (`meter_assets` SCD-2, `batch_manifests`, `extraction_*`, `delivery_ledger`, `meter_events`), and Meter Asset sync. |
| **Phase 2** | **AMI Columnar Engine (Bronze → Silver Iceberg/ClickHouse + Quarantine)** | Ship 100% source-/sink-agnostic `solutions/energy/ami` (Polars/PyArrow Pre-VEE engine, UTC/DST 23h–25h normalization, exact Decimal rollover, Quarantine-and-Continue & Surgical Reprocess pipelines) + `platform/storage` (native PyArrow C++ codecs, `obstore`/POSIX Bronze storage + Byte-Range GET, Claim-Check) + concrete `solutions/energy/connectors` adapters (streaming parsers for Landis, Itron, ZONOS, Siemens, Canonical Generic, and swappable Parquet / PyIceberg REST / ClickHouse ArrowStream / DuckDB sinks & queries). |
| **Phase 3** | **Connectors, Temporal Workflows & Kafka Bulkheads** | Expand `platform/{http_client,sftp,delivery_ledger,temporal,pubsub}` (SFTP outbound, SOAP/WS-Security/mTLS, REST/OAuth2, Kafka + Schema Registry, Two-Phase Delivery Ledger) + `solutions/energy/connectors` + `solutions/energy/workflows` (per-HES Child Workflows, Outage Micro-Batch + Feeder Sweep, Transactional Sync). |
| **Phase 4** | **Energy Operations Cockpit (`api` + `web`)** | Port `@soopa/ip-ui` pipeline/trace/replay components; ship FastAPI `api` (OIDC + RBAC) and React 19 `web` (<2s Global Search + Diagnosis, Visual Pipeline, Live Slice Tracker, Quarantine Workbench, 4-Stage Surgical Replay + Preview Diff, Cert Health). |
| **Phase 5** | **Cloud-Agnostic Helm Cell, Air-Gap Bundle & 10M-Meter Chaos Certification** | Ship `integrena-infra` (`charts/integrena-cell` + `providers/{aws,azure,onprem}` + `airgap-bundle`), run 10M-meter / 1B-interval benchmark + simultaneous 500K-event storm chaos test proving <5s outage SLA. |
