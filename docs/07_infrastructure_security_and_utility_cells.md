# 07 — Single-Tenant Utility Cell Infrastructure, NERC CIP Security & Observability

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Cloud-Agnostic & On-Prem Companion:** [11_cloud_agnostic_and_onprem_deployment_architecture.md](./11_cloud_agnostic_and_onprem_deployment_architecture.md)  
**Dedicated Repository:** **`integrena-infra`** (Universal K8s Helm Chart `charts/integrena-cell` + Thin Provider Bootstraps `providers/{aws,azure,gcp,onprem}`)  
**Deployment Modes:** AWS (EKS) | Microsoft Azure (AKS) | GCP (GKE) | Air-Gapped Private Data Center (OpenShift / Rancher RKE2 / Bare-Metal K8s)

---

## 1. Single-Tenant Utility Cell Topology (Cloud-Agnostic Kubernetes Cell)

Every utility runs inside a **physically isolated Kubernetes Cell & Network** — zero shared databases, zero shared Kafka clusters, zero shared object buckets, and zero cross-utility network paths.

```mermaid
flowchart TD
    subgraph UtilityOnPrem["Utility Corporate / OT Network"]
        ONPREM["On-Prem HES / Oracle MDM / SAP IS-U / OMS"]
    end

    subgraph CellK8s["Isolated Utility Cell (Private Subnets / Air-Gapped K8s Cluster)"]
        subgraph Edge["Private Connectivity & Ingress"]
            PL["PrivateLink / ExpressRoute / Direct Connect / VPN"]
            ALB["Internal Ingress / ALB (OIDC: Entra ID / Keycloak + TLS 1.3)"]
            SFTP["SFTPGo Pod -> S3/MinIO (or Managed SFTP)"]
        end

        subgraph Apps["Stateless App Layer (Universal Helm Chart: charts/integrena-cell)"]
            TEMP_SVC["Temporal Server Cluster"]
            STORM_SVC["storm-outage-worker (KEDA Auto-Scale 2..30)"]
            AMI_SVC["ami-bulk-worker (4 vCPU / 8-16 GB RAM)"]
            CMD_SVC["command-erp-worker (Per-HES Queues)"]
            API_SVC["ops-api + ops-ui (Pure HTTP Serving)"]
            POLARIS["Apache Polaris (Iceberg REST Catalog)"]
        end

        subgraph Stateful["Stateful Data Layer (Managed Cloud OR On-Prem K8s Operators)"]
            PG["PostgreSQL 16 HA (CloudNativePG / RDS / PG Flex)"]
            KAFKA["Kafka Protocol + Schema Registry (Strimzi / Redpanda / MSK / Event Hubs)"]
            OBJ["S3-Compatible Object Storage (MinIO WORM / S3 WORM / ADLS)"]
            CH["ClickHouse Cluster (Optional Hot Serving Sink)"]
            SEC["External Secrets Operator -> Vault / OpenBao / AWS SM / Azure KV"]
        end

        subgraph Obs["Observability & SIEM"]
            OTEL["OTel Collector"]
            GRAF["Grafana LGTM / Utility Datadog / Splunk"]
        end
    end

    ONPREM <--> PL
    PL <--> ALB --> API_SVC
    PL --> SFTP --> OBJ
    Apps <--> PG
    Apps <--> KAFKA
    Apps <--> OBJ
    Apps <--> POLARIS
    Apps <--> CH
    Apps --> SEC
    Apps -.-> OTEL --> GRAF
```

---

## 2. Expand-and-Contract Infrastructure Separation

Every utility cell is strictly split into **two independent deployment layers** inside `integrena-infra` + `utility-<customer>/deploy/`:

| Layer | Deployed By | Resources Owned | Rollout Cadence |
| :--- | :--- | :--- | :--- |
| **`providers/{aws,azure,onprem}` (Stateful Bootstrap)** | `provision-infra.yml` (Manual CAB approval in Prod) | Private Network, K8s Cluster (EKS/AKS/OpenShift), KMS/Vault, PostgreSQL 16 HA, Kafka/Redpanda, S3/MinIO WORM Buckets, Optional ClickHouse, External Secrets Store | Rare (infra upgrades only) — **MUST complete before Helm app rollout consumes new endpoints** |
| **`charts/integrena-cell` (Stateless Helm Chart)** | `deploy-apps.yml` (Automated Dev→QA; Gated UAT→Prod; Offline Air-Gap Tarball) | Temporal Server, `storm-outage-worker`, `ami-bulk-worker`, `command-erp-worker`, `ops-api`, `ops-ui`, `sftpgo`, `polaris`, K8s `NetworkPolicy` bulkheads, Alembic migration Job, OTel alerts | Frequent (utility flow releases & core upgrades via Cosign-signed OCI digests) |

* **Zero Runtime Cloud Discovery:** App containers NEVER call AWS/Azure/GCP APIs at runtime; all endpoints, bucket URIs, and mounted secret paths are injected deterministically via Helm values and External Secrets Operator.

---

## 3. NERC CIP & Enterprise Utility Security Controls (Cloud & On-Prem)

1. **Zero Public Exposure:** PostgreSQL, Kafka, Temporal, Object Storage (S3/MinIO), and worker pods reside strictly in **private isolated subnets / air-gapped VLANs** with zero public IPs. Access to `ops-ui` / `ops-api` runs strictly over Internal Ingress + Utility VPN / PrivateLink / ExpressRoute.
2. **Encryption Everywhere:**
   * **At Rest:** Dedicated **per-utility Customer-Managed Encryption Key** (AWS KMS CMK, Azure Key Vault HSM, or On-Prem HashiCorp Vault/OpenBao KMS) encrypting Bronze/Silver/Gold object storage, PostgreSQL volumes & snapshots, Kafka broker disks, and secret stores. BYOC/On-Prem utilities retain 100% key custody.
   * **In Transit:** TLS 1.3 everywhere internally and externally; **mTLS** for HES/MDM/SAP IS-U connections.
3. **Immutable Regulatory Audit (WORM):** Bronze object storage enables **S3 Object Lock (WORM)** — natively supported on both Amazon S3 and On-Prem **MinIO** — with utility-configurable retention (typically 3–7 years for billing disputes) + lifecycle archival.
4. **Least-Privilege Bulkheads (K8s `NetworkPolicy` + ServiceAccount RBAC):**
   * `ami-bulk-worker` pods: Read Bronze + Write Silver/Quarantine + Postgres + Kafka (blocked at L3/L4 from HES mTLS private keys!).
   * `storm-outage-worker` pods: Read `energy.outages.realtime` + Postgres outages + OMS secret only (blocked from Bronze/Silver billing data!).
   * `command-erp-worker` pods: Mounted strictly with HES/MDM/SAP ESO secrets and egress-restricted to allowlisted utility endpoints.
5. **Supply-Chain Integrity:** All OCI container images built in CI are scanned with Trivy (0 Critical/High CVEs), CycloneDX SBOM-generated, and signed with Cosign (verifiable offline in air-gapped data centers).

---

## 4. Disaster Recovery (RPO / RTO) & Multi-Cloud / Stack Swappability

### Disaster Recovery Targets (Per Utility Cell)
| Failure Scenario | Target RPO | Target RTO | Mechanism |
| :--- | :--- | :--- | :--- |
| **Single-AZ / Node Outage** | **0 (Zero Loss)** | **< 2 minutes** | HA PostgreSQL failover (CloudNativePG / RDS / PG Flex), 3-broker Kafka (`min.insync.replicas=2`), Multi-Zone K8s pods |
| **Accidental Data / Schema Corruption** | **< 5 minutes** | **< 30 minutes** | PostgreSQL Point-in-Time Recovery (35-day WAL PITR) + Apache Iceberg snapshot rollback (`rollback_to_snapshot`) |
| **Full Site / Region Failure** | **< 15 minutes** | **< 2 hours** | Cross-Region / Cross-Site Bucket Replication (S3 CRR / MinIO Site Replication) for Bronze WORM & Silver Iceberg + encrypted PG snapshots + Helm cell re-hydration |

### Stack & Cloud Swappability Matrix (Hexagonal Ports)
Because `integrena-canonical`, `integrena-ami`, and `integrena-connectors` depend strictly on abstract ports and open wire protocols, any utility can swap infrastructure layers with zero domain/workflow rewrite:

| Layer | Cloud-Agnostic Default | Swappable Alternatives (Same Port Contract) |
| :--- | :--- | :--- |
| **Silver / Hot Time-Series Store** | `IcebergSilverAdapter` (Polaris Iceberg REST + S3/MinIO) + DuckDB | **`ClickHouseSilverAdapter`** (native `ArrowStream` ingest, `ReplacingMergeTree(revision)`), `CompositeSilverSink` (Iceberg + ClickHouse), or Snowflake/Databricks |
| **Event Streaming Bus** | Apache Kafka Wire Protocol (Redpanda / Strimzi) | Amazon MSK, Confluent Cloud, or Azure Event Hubs (Kafka API) |
| **Object Storage & Secrets** | `obstore` S3-Compatible API (MinIO / S3) + K8s External Secrets Operator | Azure ADLS Gen2 + Key Vault, GCP GCS + Secret Manager, or On-Prem OpenBao/Vault |
| **Container Orchestrator** | Kubernetes (`charts/integrena-cell` Helm Chart) | Amazon EKS, Azure AKS, GCP GKE, Red Hat OpenShift, Rancher RKE2, Bare-Metal K8s |

---

## 5. OpenTelemetry Observability & SLI/SLOs

* **Zero Stdlib Logging:** Every Python service uses `structlog` + OTel auto/manual instrumentation (zero `import logging`, zero `print()`, zero f-strings in log messages).
* **Mandatory Correlation Context on Every Span & Log:**
  `trace_id`, `correlation_id`, `batch_id`, `hes_vendor`, `slice_id`, `workflow_id`, `meter_count` (never logging PII/customer addresses).
* **Production SLOs & PagerDuty/Opsgenie Alert Triggers:**
  * **Storm Outage Latency SLO:** P99 `outage_detected → oms_notified` **< 5.0 seconds** (alert at >3s sustained for 1 min).
  * **AMI Completeness SLO:** ≥ 99.9% of active meters reporting expected intervals within the utility's morning billing window (alert on completeness drop >0.5%).
  * **Quarantine Spike Alert:** >1.0% of rows in any HES batch quarantined (indicates vendor format drift or missing MeterAsset sync).
  * **Zero-Loss Integrity Alert:** Any `BatchManifest` failing reconciliation or stuck in `PROCESSING` > 30 min → immediate P1 page.
  * **Certificate Expiry Alert:** mTLS cert `< 30d` (Warning) / `< 7d` (Critical).

---

## 6. Utility Cell T-Shirt Sizing & Estimated Monthly Cloud Footprint

| Tier | Utility Profile | PostgreSQL 16 HA | Kafka / Redpanda | K8s Compute (Workers + Temporal + Ops + SFTPGo + Polaris) | Object Storage (Bronze/Silver) + Optional ClickHouse | Est. Monthly Cloud Equivalent |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Small (Co-op / Muni)** | 100K meters (~10M rows/day) | 2 vCPU / 16 GB HA | 3 small brokers | ~12 vCPU total | ~500 GB/yr | **~\$1,800 – \$2,800 / mo** |
| **Medium (Regional Utility)** | 1M meters (~100M rows/day) | 4 vCPU / 32 GB HA | 3 medium brokers | ~32 vCPU total (burst to 80 in storms) | ~5 TB/yr (+ ClickHouse node) | **~\$4,500 – \$7,500 / mo** |
| **Large (IOU)** | 5M–10M meters (~1B rows/day) | 8 vCPU / 64 GB HA + Replica | 6 large brokers | ~80 vCPU baseline (burst to 250 in storms/backfills) | ~40 TB/yr (+ ClickHouse HA) | **~\$14,000 – \$24,000 / mo** |

*(Runs equivalently on AWS EKS, Azure AKS, GCP GKE, or existing On-Premises Kubernetes hardware at marginal capex — representing <5% of typical \$300K–\$2M annual utility software contracts.)*
