# 08 — Testing Strategy, Utility Simulators & 10M-Meter Scale Verification

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Methodology:** Strict Red-Green-Refactor (TDD), Zero Mocks for Pure Domain Logic, Real Local Infrastructure for Integration & Chaos Proof

---

## 1. The 5-Layer Testing Pyramid

| Layer | Scope & Tooling | Speed | What It Proves |
| :--- | :--- | :--- | :--- |
| **Layer 1: Pure Domain & VEE Unit Tests** | `pytest` (zero mocks, zero DB, zero Docker) | <2 sec | IEC 61968-9 invariants, `Result[T, E]` paths, DST 23h/25h edge cases, CT/PT multipliers, solar bi-directional flow, 5/6-digit register rollovers, zero-loss reconciliation math. |
| **Layer 2: Golden-File Parser Contract Tests** | `pytest` + Polars/PyArrow against real sanitized vendor payloads | <5 sec | Exact parsing & Quarantine behavior on real Landis+Gyr CMEP, Itron MultiSpeak XML, **ZONOS DLMS/OBIS JSON** (`ZONOS_sample_DBReadfor_Profiles.json`), Siemens EnergyIP XML/NDJSON, malformed UTF-8, and duplicate/revised records. |
| **Layer 3: Temporal Workflow Time-Skipping & Replay Tests** | `WorkflowEnvironment.start_time_skipping()` + `temporalio.worker.Replayer` | <5 sec | Tests **6-hour MDM extract SLA timeouts**, per-HES Child Workflows, out-of-order async signals, live `@workflow.query` progress, AND **NonDeterminism regression checks** against exported production histories in CI. |
| **Layer 4: Narrow Integration Tests** | Real local PostgreSQL 16 (nested `SAVEPOINT` rollbacks) + Redpanda + MinIO S3 + Polaris Iceberg REST (and optional ClickHouse container) | <30 sec | SQLAlchemy explicit mappers, SCD-2 meter-swap joins, `ck_batch_zero_loss` DB constraint, `delivery_ledger` two-phase idempotency, Iceberg/ClickHouse `SilverReadingsSinkPort` contract parity, FastAPI OIDC/RBAC fail-closed `503`. |
| **Layer 5: Scale, Soak & Storm Chaos Verification** | `simulators/` + `utility-reference-sandbox` on a Kubernetes Utility Cell | 15–30 min (release gate) | Proves 10M-meter / 1B-interval throughput, bounded worker RAM (<2 GB), zero data loss on worker `SIGKILL`, and **<5s Storm Outage SLA during simultaneous 50M-row billing backfill**. |

---

## 2. Mandatory Energy Edge-Case Test Matrix (Non-Negotiable)

Every core release (`integrena-core`) MUST pass these exact automated test cases:

1. **DST Spring Forward (23-Hour Day):** `America/Chicago` second Sunday of March — validates 92 valid 15-min intervals (not 96) and quarantines impossible `02:15` local timestamps as `INVALID_TIMESTAMP`.
2. **DST Fall Back (25-Hour Day):** `America/Chicago` first Sunday of November — validates 100 valid 15-min intervals with distinct UTC timestamps (`01:00-05:00` vs `01:00-06:00`), and quarantines offset-less ambiguous timestamps as `AMBIGUOUS_DST_MISSING_OFFSET`.
3. **Register Rollover:** Cumulative 5-digit dial wrapping `99995.0 → 00010.5` produces `+15.5 kWh` tagged `REGISTER_ROLLOVER_ADJUSTED`.
4. **Solar Net-Metering vs. Standard Negative Fraud:** Negative values accepted and channel-split on `is_solar_bidirectional=True`; quarantined (`NEGATIVE_CONSUMPTION_VALUE`) on standard meters.
5. **Quarantine-and-Continue Reconciliation:** 1,000,000-row batch with 250 intentionally corrupted rows (bad XML, unknown meter, negative reading) delivers **999,750 valid rows** to Silver & MDM and writes **250 rows** to `quarantine.parquet` with exact `raw == valid + quarantined + duplicate` proof.
6. **Two-Phase Delivery Idempotency:** Re-running a completed SAP IS-U / MDM delivery activity 3 times makes **exactly 1** HTTP/Kafka call and returns the cached `external_ack_id` on retries 2 and 3.
7. **HTTP 429 `Retry-After` Compliance:** Mock SAP IS-U returns `429 Retry-After: 45` → verifies Temporal reschedules with exact 45-second delay without marking the job failed.
8. **ZONOS DLMS/OBIS Billing Profile & Dual-Timestamp Fidelity:** Parses `ZONOS_sample_DBReadfor_Profiles.json` verifying TOU tariff tiers `1-0:1.8.0*255`..`1.8.8*255`, `kVAh` (`1-0:9.8.0*255`), Max Demand `kW`/`kVA` preserving distinct `capturedAt` (`2026-10-31`) vs `measuredAt` (`2026-10-07`), `statusWord`, and `revision` superseding (`revision=1` overwrites `revision=0` in Iceberg/ClickHouse).
9. **SCD Type-2 Meter Swap Backfill Accuracy:** Meter A swapped for Meter B at `service_point_id=SP-100` on Oct 15; backfilling Oct 1–30 assigns Oct 1–14 readings to Meter A's historical multiplier and Oct 15–30 to Meter B accurately.
10. **Storm Outage Micro-Batch & Feeder Escalation Sweep:** Injects 500,000 Last-Gasp events over 120 seconds across 100 feeders; verifies <1s OMS alert P99 (zero Temporal start storm), feeder-grouped escalation after 4 hours, and clean cancellation when `OutageRestored` arrives before sweep.
11. **Temporal Replay Non-Determinism Gate:** Replays archived production `MdmHesExtractWorkflow` JSON histories through `temporalio.worker.Replayer` on every PR so in-flight workflows can never break on deploy.
12. **Helm & Provider Infrastructure Contract Tests (`integrena-infra`):** Automated `helm unittest`, `kubeconform`, Trivy K8s checks, and provider IaC contract tests assert zero public DB/object buckets, WORM Object Lock enabled on Bronze (S3/MinIO), KMS/Vault encryption at rest, K8s `NetworkPolicy` bulkhead enforcement, and zero cloud SDK imports inside application packages.

---

## 3. Built-In Utility Simulator Suite (`simulators/`)

Included inside `integrena-core` so engineers and CI never depend on live utility networks:

* **Landis+Gyr Simulator:** REST extract endpoint + deterministic CMEP CSV generator (configurable row counts, error injection, 429 throttling, async SFTP drop delay).
* **Itron MultiSpeak SOAP Simulator:** SOAP 1.2 + WS-Security endpoint + streaming MultiSpeak XML generator (supports 2 GB file generation with DST/rollover/corrupt-row injection).
* **Siemens EnergyIP Simulator:** REST/XML command receiver + NDJSON interval emitter.
* **Oracle MDM & SAP IS-U Simulators:** Consumes Kafka + S3 claim-check + SOAP/REST billing upserts, verifies zero duplicates, and injects configurable `429`/`503` brownouts.
* **Hurricane Storm Generator:** Fires **500,000 synthetic "Last Gasp" outage events over 120 seconds** onto `energy.outages.realtime` while `ami-bulk-worker` simultaneously ingests 50M historical interval readings — certifying bulkhead isolation before every major release.

---

## 4. Mandatory CI Quality Gates (Every PR)

### Python (`integrena-core` & `utility-<customer>`)
1. `uv run ruff check .` & `uv run ruff format --check .` (zero warnings, zero file-level `# ruff: noqa`)
2. `uv run mypy platform solutions apps simulators scripts migrations` (`--strict`, zero `# type: ignore`, zero `typing.Any`)
3. `uv run tach check` (strict 29-package 2-layer DAG + AST cross-package DAG, pure-domain, Option B engine purity, cloud-agnostic, and no-logging guards)
4. `semgrep --config=.semgrep/integrena-rules.yml --error platform solutions apps simulators scripts migrations` (enterprise static security & architecture analysis)
5. `pytest -W error::ResourceWarning` Pyramid Markers (`unit`, `narrow_integration`, `integration`, `e2e`) with **Enforced Per-Package Coverage Thresholds (`scripts/check_coverage.py`)**:
   * **Pure Business Logic (`platform/seedwork`, `platform/authz/domain`, `solutions/energy/canonical`):** **≥ 90%**
   * **All Other Core Packages (`platform/*`, `solutions/energy/{store,ami,connectors,workflows}`, `apps/{api,worker}`, `simulators`):** **≥ 80%**
   * **Utility Customer Repos (`utility-<customer>`):** **≥ 85%**
6. **OCI Docker Build + Trivy CRITICAL CVE Scan** (`Dockerfile.runtime`, `Dockerfile.api`, `utility-<customer>/Dockerfile`) + **Trivy K8s Misconfiguration Scan** (`integrena-infra`).

### TypeScript (`core/services/web` & `core/ui`)
1. `pnpm run typecheck:web` (`tsc --noEmit`)
2. `pnpm run lint:web` (`oxlint`)
3. `pnpm run test:web` (`vitest run`)
4. `pnpm run build:web`
