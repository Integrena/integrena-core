# 05 — Connectors, Legacy Utility Protocols & Outbound Delivery Ledger

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Package:** `solutions/energy/connectors` (`energy_connectors` — Hexagonal Energy Ports & Stateless Protocol Adapters consuming `platform/{http_client,storage,delivery_ledger,connections}`, with `platform/olap` injected at Composition Root)

---

## 1. Hexagonal Connector Architecture (`N + M`, Never `N × M`)

Every external system adapter in `solutions/energy/connectors` (`energy_connectors`) translates strictly between **Vendor Wire Dialect ↔ `energy_canonical` / `energy_ami` / `platform/{http_client,storage,delivery_ledger,connections}` ports** (while `platform/sftp` and `platform/olap` are wired at the Composition Root). Connectors never import Temporal, FastAPI, or SQLAlchemy — they are pure, independently unit-testable adapters assembled and injected at the Composition Root (`apps/api` or `apps/worker`).

```python
class HesConnectorPort(Protocol):
    """Outbound HES command adapter (REST, MultiSpeak SOAP, EnergyIP)."""

    vendor: HesVendor

    async def dispatch_interval_extract(
        self,
        slice_spec: HesSliceDispatchSpec,
    ) -> Result[HesDispatchAck, ConnectorError]: ...

    async def send_device_command(
        self,
        cmd: DeviceControlCommand,
    ) -> Result[HesDispatchAck, ConnectorError]: ...


class MdmEgressPort(Protocol):
    """Protocol-aware delivery of Silver Canonical batches to MDM (Kafka or S3/SFTP Claim-Check)."""

    async def deliver_silver_batch(
        self,
        *,
        silver_s3_uri: str,
        correlation_id: str,
        idempotency_key: str,
        metadata: BatchDeliveryMetadata,
    ) -> Result[DeliveryReceipt, ConnectorError]: ...


class ErpConnectorPort(Protocol):
    """Idempotent ERP / Billing delivery adapter (SAP IS-U, Oracle CC&B)."""

    async def upsert_billing_read(
        self,
        read: CanonicalRegisterReading,
        *,
        idempotency_key: str,
    ) -> Result[DeliveryReceipt, ConnectorError]: ...
```

---

## 2. Transport & Legacy Utility Protocol Matrix

| Protocol / Transport | Implementation | Utility Systems Served | Enterprise Hardening |
| :--- | :--- | :--- | :--- |
| **Inbound SFTP Ingress** | **SFTPGo (OSS in K8s → S3/MinIO)** *(or optional AWS Transfer Family on AWS)* | Landis+Gyr CMEP drops, Itron SFTP batches, Sensus exports | 100% cloud-agnostic & air-gap compatible; SSH key + IP allowlist per vendor; direct S3/MinIO Bronze write triggers Webhook/Kafka → Temporal automatically. |
| **SOAP 1.1/1.2 + MultiSpeak + WS-Security** | `httpx` + `lxml` + `zeep` | Itron OpenWay/Riva, Oracle Utilities MDM, SAP IS-U, OMS | X.509 WS-Security signing, mutual TLS (mTLS) client certs mounted via K8s External Secrets (Vault / Key Vault / AWS SM), strict XML schema validation, zero XXE (`resolve_entities=False`). |
| **REST + OAuth2** | `httpx.AsyncClient` (pooled HTTP/2) | Landis+Gyr Gridstream REST, modern MDM/CIS APIs | Automatic OAuth2 token refresh with single-flight lock, explicit connect/read timeouts, circuit breaker per endpoint, exact `Retry-After` header parsing on `429`/`503`. |
| **Apache Kafka** | `confluent-kafka` (`librdkafka`: SASL/SCRAM + OAUTHBEARER + mTLS + Cooperative Sticky) + **Schema Registry** | MDM real-time interval streaming, OMS outage bus | Partitioned strictly by `meter_serial` for per-meter ordering; `acks="all"`, `enable_idempotence=True`, Protobuf/JSON Schema compatibility checks via Schema Registry (blocks breaking producer changes in CI). |
| **Object / SFTP Claim-Check Spillover** | `obstore` (Rust `object_store` — S3/MinIO/ADLS/GCS, zero `boto3`) + `asyncssh` | Huge MDM/ERP batches (>10 MB) | Automatic protocol switching: batches ≤10 MB stream over Kafka; batches >10 MB write a ZSTD Parquet/CSV artifact to `claim-check/outbound/` (or MDM SFTP) and publish only a lightweight signed claim-check pointer event to Kafka. |

---

## 3. Supported Utility Adapter Suite (`energy_connectors`)

### Head-End Systems (`hes/`)
1. **`landis_gyr`:** REST API extract requests (OAuth2 + mTLS) + CMEP / CSV SFTP ingress parser pairing.
2. **`itron`:** MultiSpeak / IEC 61968-9 SOAP 1.2 + WS-Security extract dispatch + async SOAP callback webhook / SFTP XML pickup.
3. **`zonos`:** REST/JSON DBRead Billing & Load Profile connector (`ZONOS_DBRead_SchemaforProfiles`) supporting DLMS/COSEM OBIS registers, TOU tiers, and `revision`/`statusWord` extraction.
4. **`siemens`:** EnergyIP XML/REST command adapter + interval batch ingestion.
5. **`sensus`:** FlexNet REST/SFTP adapter.

### Async SFTP / Webhook Correlation Strategy (Solicited vs. Unsolicited)
Because most HES SFTP drops do not carry Integrena's internal `slice_id`, ingress uses a deterministic **3-Tier Correlation Resolver**:
1. **Explicit Correlation:** Read `correlation_id` from SOAP header, HTTP query/header, or SFTP subfolder/filename convention.
2. **Solicited Slice Window Matcher:** If absent, match `(hes_vendor, date_range, meter_serial_overlap)` against open `extraction_slices` in `DISPATCHED` state.
3. **Unsolicited Scheduled Drop:** If no open slice matches, classify as a scheduled daily/monthly HES push (`correlation_id = NULL`) and stream Silver directly to MDM without blocking on `MdmHesExtractWorkflow`.

### Enterprise Systems (`enterprise/`)
1. **`oracle_mdm`:** Kafka interval streamer + S3/SFTP claim-check fallback + SOAP/REST command ingress & completion callback.
2. **`sap_isu`:** OData / SOAP billing register upsert + Equipment/Meter master-data sync with strict 429 backoff.
3. **`oms_generic`:** Ultra-low-latency Kafka / REST *"Last Gasp"* outage & restoration publisher.

---

## 4. Two-Phase Outbound Delivery Ledger (Exactly-Once Side-Effect Guarantee)

Temporal Activities guarantee **at-least-once** execution. To guarantee **never double-posting** a billing read or remote disconnect command to SAP IS-U or MDM, every outbound connector call passes through the **Two-Phase Outbound Delivery Ledger** (`delivery_ledger` in PostgreSQL):

```mermaid
sequenceDiagram
    participant Act as Temporal Activity
    participant PG as PostgreSQL (delivery_ledger)
    participant Conn as Connector (mTLS/OAuth2)
    participant Target as MDM / SAP IS-U / HES

    Act->>PG: Phase 1: INSERT delivery_ledger (idempotency_key, status=IN_FLIGHT) ON CONFLICT DO NOTHING
    alt Already DELIVERED
        PG-->>Act: Return cached DeliveryReceipt (zero duplicate call!)
    else Acquired IN_FLIGHT lock
        Act->>Conn: Execute transport call (with Idempotency-Key header)
        Conn->>Target: HTTPS/SOAP/Kafka request
        alt 2xx Success
            Target-->>Conn: 200 OK (external_ack_id)
            Act->>PG: Phase 2: UPDATE status=DELIVERED, external_ack_id, delivered_at
        else 429 Rate Limited / 5xx Transient
            Target-->>Conn: 429 Retry-After: 30
            Act->>PG: Phase 2: UPDATE status=RETRYING, http_status_code=429
            Act-->>Act: Raise RetryableRateLimitError(retry_after=30s) for Temporal
        else 4xx Terminal Rejection
            Target-->>Conn: 400/422 Business Validation Error
            Act->>PG: Phase 2: UPDATE status=FAILED, http_status_code=422
            Act-->>Act: Raise NonRetryableConnectorError -> Surfaces in Ops Cockpit
        end
    end
```

---

## 5. Secrets, mTLS Certificates & Zero-Credential Leakage

* **Zero Plaintext Secrets in Git or Env Files:** `config/prod.yaml` contains **only** logical secret references (e.g., `secret_ref: itron-mtls-cert`). Kubernetes **External Secrets Operator (ESO)** syncs secrets from HashiCorp Vault / OpenBao (on-prem), AWS Secrets Manager, or Azure Key Vault into mounted read-only tmpfs volumes — **zero cloud secret SDKs in application code**.
* **In-Memory Ephemeral Caching:** `SecretProviderPort` caches decrypted secrets/certs in memory with a 5-minute TTL and automatic refresh on `401 Unauthorized`.
* **Proactive Certificate Expiry Monitoring:** A daily Temporal Cron workflow (`CertificateHealthWorkflow`) inspects every configured mTLS X.509 certificate's `not_valid_after` timestamp, emitting warning alerts at **30 days** and critical PagerDuty/Ops Cockpit alerts at **7 days** — preventing silent midnight production outages caused by expired utility certificates.
* **Structured Log Scrubbing:** `structlog` processors strip `Authorization`, `Cookie`, `WSSE`, `Password`, `PrivateKey`, and `Token` fields globally across all connectors.
