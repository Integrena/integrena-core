# Utility Simulators, Replay Gate & Outage Burst Benchmark Suite

Zero-external-dependency utility simulators and scale verification harness for `integrena-core`
(strictly excluded from production runtime OCI images and enforced non-importable from production
packages via `tach.toml`).

## Packages

- `simulators.common` — Deterministic `ChaosEngine` (429 `Retry-After`, 503 brownouts, vendor faults, malformed bodies), `MeterFleetSpec`, `ErrorInjectionProfile`, and `AsgiHttpClientAdapter`.
- `simulators.landis_sim` — Landis+Gyr Gridstream REST extract/command ASGI server + streaming CMEP CSV generator (with optional Bronze drop).
- `simulators.itron_sim` — Itron OpenWay MultiSpeak SOAP 1.1/1.2 + WS-Security ASGI server + streaming MultiSpeak XML generator.
- `simulators.zonos_sim` — ZONOS DBRead DLMS/OBIS JSON billing profile generator (TOU tiers, dual `capturedAt`/`measuredAt`, revision superseding, power-fail status word) + ASGI server.
- `simulators.siemens_sim` — Siemens EnergyIP REST ASGI server + streaming Wh/kWh NDJSON generator.
- `simulators.mdm_sap_sim` — Oracle MDM (Inline + S3 Claim-Check), SAP IS-U OData v2/v4 (`POST`/`PATCH` + `OData-EntityId`), and OMS outage receiver with latency telemetry and chaos injection.
- `simulators.outage_burst_bench` — Concurrent Outage Burst + AMI Backfill benchmark runner proving `<5s` P99 outage SLA, exact `raw == valid + quarantined + duplicate` reconciliation, bounded RAM, and SIGKILL crash recovery.
- `simulators.replay_gate` — Temporal `Replayer` non-determinism CI gate for archived Energy workflow histories.

## CLI Usage

```bash
# Fast CI certification preset (5K outage events + 9,625 AMI rows + 3-way crash recovery)
uv run python -m simulators.outage_burst_bench.cli --preset ci

# Full high-volume burst profile (500K outage events + sharded simultaneous AMI backfill)
uv run python -m simulators.outage_burst_bench.cli --preset full-burst --output-json /tmp/outage_burst_report.json

# Temporal Replay Non-Determinism CI Gate (all 6 golden Energy workflow histories)
uv run python -m simulators.replay_gate.cli --history-dir simulators/fixtures/temporal_histories --require-all-workflows
```
