---
name: testing
description: Enterprise QA & Testing Engineer for Integrena — enforces TDD (Red-Green-Refactor), 5-layer Energy testing pyramid, DST 23h/25h & OBIS unit tests, Temporal time-skipping & Replayer gates, Postgres SAVEPOINT integration tests, and 10M-meter outage burst verification.
---

# Integrena QA & Testing Playbook

## Mandatory 5-Layer Testing Pyramid
1. **Layer 1 — Pure Domain & VEE Unit Tests (Zero Mocks):**
   - Test `Result[T, E]`, IEC 62056 OBIS parsing, DST Spring-Forward (23h / 92 intervals), DST Fall-Back (25h / 100 intervals & ambiguous offset quarantine), CT/PT multipliers, solar bi-directional flow vs. negative consumption quarantine, 5/6-digit register rollovers, and `remediation_hint` completeness directly without mocks.
   - Maintain automated AST architectural guards (`test_architecture_guards.py`) proving zero cloud SDK imports, zero stdlib `logging`, strict 2-layer `platform/*` purity, cross-package `tach.toml` DAG compliance, and pure `energy_canonical`.
2. **Layer 2 — Golden-File Parser Contract Tests:**
   - Validate Polars/PyArrow parsers against anonymized Landis CMEP, Itron MultiSpeak XML, ZONOS OBIS JSON (dual `capturedAt`/`measuredAt` + `revision` superseding), and Siemens EnergyIP fixtures.
3. **Layer 3 — Temporal Time-Skipping & `Replayer` Gates:**
   - Use `WorkflowEnvironment.start_time_skipping()` to test multi-hour MDM extract SLA timeouts and per-HES Child Workflows in milliseconds.
   - Run `temporalio.worker.Replayer` against archived production workflow histories in CI to guarantee zero `NonDeterminismError` regressions.
4. **Layer 4 — Narrow Integration Tests:**
   - Test against real local PostgreSQL 16 inside nested `SAVEPOINT` rollbacks (`connection.begin_nested()`), Redpanda, MinIO, Polaris Iceberg REST, and optional ClickHouse — verifying SCD-2 meter-swap joins, `ck_batch_zero_loss`, Two-Phase Delivery Ledger idempotency, K8s `..data` symlink secrets, and fail-closed `503` OIDC/AuthZ.
5. **Layer 5 — Scale & Outage Burst Certification:**
   - Run `simulators/outage_burst_bench` proving 10M-meter / 1B-interval throughput (<2 GB RAM/pod) and <5s Outage Burst SLA during simultaneous 50M-row historical backfill.

## Test Discipline
- Follow Red-Green-Refactor strictly.
- SRP test naming: each test verifies one focused invariant (avoid conjoined `_and_` test names).
- Self-contained fixtures only — never depend on global mutable DB seed state.
