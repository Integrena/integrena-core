# 11 — Cloud-Agnostic, Private Cloud & Air-Gapped On-Premises Deployment Architecture

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Dedicated Repository:** **`integrena-infra`** (`2 + N` Repo Topology)  
**Supported Targets:** AWS (EKS) | Microsoft Azure (AKS) | GCP (GKE) | Private Cloud / Bare Metal / Air-Gapped On-Prem Data Centers (OpenShift, Rancher RKE2, k3s)

---

## 1. The Zero-Cloud-Lock-In Principle

Real electric, gas, and water utilities operate across wildly different hosting mandates:
* North American / European IOUs on **AWS** or **Microsoft Azure** (often tied to Microsoft Entra ID).
* State / Government DISCOMs and NERC-CIP OT networks mandating **Private Data Centers or Air-Gapped On-Premises Kubernetes** (OpenShift / VMware / Bare Metal) with **zero public internet connectivity**.

To serve every utility from **one single codebase** without forks or rewrites, Integrena enforces a strict **Open-Wire-Protocol Law**:

> **Hard Architectural Law:** Core application packages in `integrena-core` MUST NEVER import cloud-vendor SDKs (`boto3`, `azure-*`, `google-cloud-*`) for core runtime paths. Every core integration runs exclusively over open wire protocols (`kafka://`, S3-compatible HTTP, Iceberg REST, PostgreSQL, OIDC, OTLP) and standard Kubernetes primitives. If a specific utility mandates a cloud-proprietary broker (e.g., AWS SQS/SNS or GCP Pub/Sub), it plugs in via a thin optional adapter package (`pubsub-aws` / `pubsub-gcp`) registered into `BrokerTransportRegistry` — keeping air-gapped on-prem and cross-cloud OCI images 100% free of third-party cloud SDKs.

---

## 2. Open Protocol Stack Mapping Across Every Hosting Target

| Platform Capability | Open Wire Protocol Used by App Code | AWS Target | Microsoft Azure Target | Private Cloud / Air-Gapped On-Prem |
| :--- | :--- | :--- | :--- | :--- |
| **Compute & Bulkheads** | **Kubernetes (1 Universal Helm Chart)** | Amazon EKS | Azure AKS | Red Hat OpenShift / Rancher RKE2 / Bare-Metal K8s |
| **Object Storage (Bronze / Silver / Claim-Check)** | **S3-Compatible HTTP API** (`obstore` / Rust `object_store`) | Amazon S3 (Object Lock WORM) | Azure Blob / ADLS Gen2 (native `obstore` or S3 Gateway) | **MinIO** or **Ceph RGW** (native S3 Object Lock WORM!) |
| **Lakehouse Table Format** | **Apache Iceberg REST Catalog** (Open HTTP Spec) | **Apache Polaris** / Lakekeeper *(or Glue Iceberg REST)* | **Apache Polaris** / Lakekeeper on AKS | **Apache Polaris** / Lakekeeper on K8s |
| **Event Streaming & Storm Bus** | **Apache Kafka Wire Protocol** (`confluent-kafka` / `librdkafka`) | Amazon MSK / Confluent | Azure Event Hubs (Kafka API) / Confluent | **Strimzi Kafka** or **Redpanda** on K8s |
| **Operational Database** | **PostgreSQL 16 Wire Protocol** | Amazon RDS / Aurora Multi-AZ | Azure Database for PostgreSQL Flexible | **CloudNativePG** Operator on K8s (HA + PITR) |
| **Inbound SFTP Drop** | **SFTP → S3 API + Webhook/Kafka Event** | **SFTPGo** on EKS *(or optional AWS Transfer Family)* | **SFTPGo** on AKS | **SFTPGo** on K8s (100% air-gap compatible) |
| **Secrets & mTLS Certs** | **K8s External Secrets Operator (ESO)** → mounted files / env | AWS Secrets Manager + KMS | Azure Key Vault | **HashiCorp Vault** or **OpenBao** (OSS) |
| **Identity & SSO** | **Standard OIDC / SAML 2.0 (JWKS)** | Microsoft Entra ID / Okta | Microsoft Entra ID | **Keycloak** (self-hosted OIDC) / ADFS / Entra ID |
| **Hot Time-Series Serving (Optional)** | **ClickHouse HTTP / `ArrowStream`** | ClickHouse Cloud / K8s Operator | ClickHouse Cloud / K8s Operator | **Altinity ClickHouse Operator** on K8s |
| **Observability** | **OpenTelemetry (OTLP gRPC/HTTP)** | Grafana LGTM / Datadog | Grafana LGTM / Azure Monitor | **Grafana LGTM** / Splunk / Elastic SIEM |

---

## 3. Repository Structure of `integrena-infra`

`integrena-infra` is owned by **Cloud / Platform Security Engineering** — strictly separated from `integrena-core` (application code) so utility CloudOps/Security teams can audit infrastructure modules independently without exposing application IP.

```text
integrena-infra/
├── charts/
│   └── integrena-cell/                    # 100% CLOUD & ON-PREM AGNOSTIC HELM CHART (Versioned OCI Chart)
│       ├── Chart.yaml                     #   SemVer versioned (e.g. 1.2.0)
│       ├── values.yaml                    #   Safe defaults (Zero public services, TLS everywhere)
│       ├── values.schema.json             #   Strict JSON Schema validation for utility values files
│       └── templates/
│           ├── temporal/                  #   Self-hosted Temporal Server (Frontend/History/Matching/Worker)
│           ├── workers/
│           │   ├── storm-outage-deploy.yaml   # HPA/KEDA auto-scaling on Kafka lag (2..30 pods)
│           │   ├── ami-bulk-deploy.yaml       # High-RAM Polars/Arrow pods (4 vCPU / 8-16 GB)
│           │   └── command-erp-deploy.yaml    # Per-HES rate-limited command/ERP workers
│           ├── ops-cockpit/
│           │   ├── api-deploy.yaml        # Pure HTTP FastAPI pods (OIDC/JWKS)
│           │   └── web-deploy.yaml         # Static React 19 UI pods + Internal Ingress
│           ├── sftpgo/                    #   Optional built-in SFTPGo -> S3/MinIO ingress pod
│           ├── polaris/                   #   Apache Iceberg REST Catalog pod
│           ├── external-secrets/          #   ESO ExternalSecret manifests (mTLS certs, DB, Kafka, OAuth)
│           ├── network-policies/          #   Zero-trust K8s NetworkPolicies enforcing worker bulkheads!
│           └── observability/             #   OTel Collector + Prometheus ServiceMonitors + AlertRules
│
├── providers/                             # THIN CLOUD / ON-PREM BOOTSTRAP MODULES (OpenTofu / Terraform or Pulumi)
│   ├── aws/                               #   VPC, PrivateLink, EKS, KMS CMK, RDS PG16, MSK, S3 WORM, ESO IAM
│   ├── azure/                             #   VNet, Private Endpoints, AKS, Key Vault, PG Flex, Event Hubs, Storage
│   ├── gcp/                               #   VPC, GKE, Cloud SQL PG16, Managed Kafka, GCS, Secret Manager
│   └── onprem/                            #   K8s Operator stack: CloudNativePG, Strimzi/Redpanda, MinIO WORM,
│                                          #   OpenBao/Vault, Keycloak, Altinity ClickHouse Operator
│
├── airgap-bundle/                         # OFFLINE / AIR-GAPPED UTILITY DELIVERY TOOLKIT
│   ├── build-bundle.sh                    #   Exports signed OCI images (Cosign) + Helm chart + SBOM tarball
│   ├── import-to-private-registry.sh      #   Loads offline bundle into utility's air-gapped Harbor / Artifactory
│   └── verify-signatures.sh               #   Verifies Cosign signatures & SHA-256 checksums before deploy
│
├── shared-services/                       # Internal Integrena Software Factory (NOT deployed to customers)
│   └── registry/                          #   OCI Container + Helm + Private PyPI artifact hosting
│
└── tests/
    ├── helm_contract_tests/               # helm unittest + kubeconform + Polaris/Trivy K8s security checks
    └── provider_contract_tests/           # IaC security checks (encryption at rest, private subnets, WORM)
```

---

## 4. How Each Customer Repo (`utility-<customer>`) Deploys Anywhere

Inside **`utility-<customer>/deploy/`**, every utility pins exact versions of `integrena-cell` (Helm chart) and its custom image, choosing **whichever provider target** that utility owns:

```text
utility-acme-power/
├── deploy/
│   ├── helm/
│   │   ├── values-base.yaml               # Shared flow config, worker bulkheads, OBIS rules
│   │   ├── values-dev.yaml
│   │   ├── values-qa.yaml
│   │   └── values-prod.yaml               # Points to AWS / Azure / On-Prem endpoints & ESO SecretStore
│   └── infra/                             # Thin bootstrap calling ONE provider from integrena-infra==1.2.0
│       └── main.tf (or __main__.py)       #   e.g. providers/aws  OR  providers/azure  OR  providers/onprem
```

### Example: Same Utility App Deploying to On-Prem Data Center vs. AWS vs. Azure
* **Utility A (AWS):** Runs `providers/aws` (provisions EKS, RDS, MSK, S3 WORM) → runs `helm upgrade --install acme oci://.../integrena-cell --version 1.2.0 -f values-prod.yaml`.
* **Utility B (Azure):** Runs `providers/azure` (provisions AKS, PG Flex, Event Hubs, Blob/Key Vault) → runs the **exact same `integrena-cell` Helm chart**!
* **Utility C (Air-Gapped India/EU Private Data Center):** Imports offline signed bundle tarball into internal Harbor registry → runs `providers/onprem` (CloudNativePG + Redpanda/Strimzi + MinIO WORM + OpenBao + Keycloak) → runs the **exact same `integrena-cell` Helm chart** with **zero internet access**!

---

## 5. Kubernetes Zero-Trust NetworkPolicy Bulkheads (Enforced Everywhere)

Because the app layer runs on Kubernetes everywhere, **bulkhead security isolation works identically on AWS, Azure, and On-Premises** via K8s `NetworkPolicy`:
* `storm-outage-worker` pods can **ONLY** talk to Kafka (`energy.outages.realtime`), PostgreSQL, and OMS — **blocked at L3/L4** from S3 Bronze/Silver billing data and HES mTLS credentials.
* `ami-bulk-worker` pods can **ONLY** talk to S3/MinIO, Polaris Iceberg Catalog, ClickHouse (optional), PostgreSQL, and Temporal — **blocked** from HES/SAP mTLS credentials.
* `command-erp-worker` pods can **ONLY** reach explicitly allowlisted HES/MDM/SAP PrivateLink/VPN CIDRs.
* `api` / `web` pods accept inbound traffic **only** from the internal utility Ingress/ALB and have **zero** egress to external HES/SAP endpoints.

---

## 6. Air-Gapped / Offline Utility Release Process

1. **Build & Sign (Connected CI):** `integrena-core` + `integrena-infra` build immutable Docker images (`runtime`, `api`, `web`, `sftpgo`, `polaris`, `temporal`), generate CycloneDX SBOMs, scan with Trivy (0 Critical/High CVEs), and sign with Cosign.
2. **Package Offline Bundle:** `airgap-bundle/build-bundle.sh` produces `integrena-cell-v1.2.0-airgap.tar.zst` + SHA-256 manifest.
3. **Transfer & Verify (Utility Data Center):** Utility security team verifies Cosign signatures, pushes images to their internal Harbor/Nexus registry, and deploys via `helm upgrade --install` — **100% deterministic, zero external cloud calls**.
