# Modular Utility Component Simulator Suite, Replay Gate & Outage Burst Benchmark

Zero-external-dependency modular utility component simulators and scale verification harness for `integrena-core`
(strictly excluded from production runtime OCI images and enforced non-importable from production
packages via `tach.toml`).

## Modular Utility App Layout (`simulators/src/simulators/`)

Every external utility system owns its own isolated directory, HTTP base mount, `ChaosEngine`,
and orthogonal **`LoadProfile`** (`PAUSED | NORMAL | PEAK | CRITICAL`) × **`HealthProfile`** (`HEALTHY | DEGRADED | FAULTED`), backed by one deterministic seeded `UtilityAssetRegistry`:

- `simulators.hes` (`/hes/landis-gyr`, `/hes/itron`, `/hes/siemens`, `/hes/zonos`) — 4 isolated Head-End System simulators supporting CMEP CSV, MultiSpeak XML SOAP + WS-Security, EnergyIP NDJSON, and ZONOS DLMS/OBIS profiles, Bronze object-storage drops, vendor-scoped `MeterHesBindings` discovery, and `UtilityTopic.OUTAGES_REALTIME` outage emission.
- `simulators.cis` (`/cis/sap-isu`) — SAP IS-U CIS/ERP simulator with paginated `Consumers`, `Premises`, `ServicePoints`, `ServiceOrders`, `/oauth/token` with deterministic 401 expiry in `DEGRADED`, HMAC-SHA256 webhook pusher, and SAP OData `POST`/`PATCH` receiver.
- `simulators.gis` (`/gis/esri`) — Esri GIS Utility Network simulator with paginated `GridTopology` pull and HMAC-SHA256 topology-change webhooks.
- `simulators.eam` (`/eam/maximo`) — IBM Maximo EAM/WMS simulator with paginated `MeterAssets` & `WorkOrders` pull and HMAC-SHA256 webhooks.
- `simulators.mdm` (`/mdm/oracle`, `/mdm/itron-ee`) — Oracle MDM REST receiver (Inline SHA-256 + Claim-Check verification + extraction trigger) and Itron EE MultiSpeak SOAP receiver.
- `simulators.oms` (`/oms/core`) — OMS outage-batch & feeder-escalation receiver with `Idempotency-Key` tracking and end-to-end detection latency telemetry.
- `simulators.control` (`/sim/*`) — Simulator Control Plane API (`GET /sim/components`, `PATCH /sim/components/{id}`, `POST /sim/components/bulk-configure`, `POST /sim/components/{id}/tick`, `GET /sim/reconcile`, `POST /sim/reset`), opt-in async emitter supervisor (`SIM_AUTO_EMIT=true`), and CLI.
- `simulators.outage_burst_bench` — Concurrent Outage Burst + AMI Backfill benchmark runner proving `<5s` P99 outage SLA, exact `raw == valid + quarantined + duplicate` reconciliation, bounded RAM, and SIGKILL crash recovery.
- `simulators.replay_gate` — Temporal `Replayer` non-determinism CI gate for archived Energy workflow histories.

## CLI Usage

```bash
# Inspect and control running local utility component simulators (http://127.0.0.1:9100)
uv run python -m simulators.control.cli status
uv run python -m simulators.control.cli set hes_landis_gyr --load CRITICAL --health HEALTHY
uv run python -m simulators.control.cli set oms_core --load NORMAL --health DEGRADED
uv run python -m simulators.control.cli tick hes_landis_gyr
uv run python -m simulators.control.cli reconcile
uv run python -m simulators.control.cli reset

# Fast CI certification preset (5K outage events + 9,625 AMI rows + 3-way crash recovery)
uv run python -m simulators.outage_burst_bench.cli --preset ci

# Full high-volume burst profile (500K outage events + sharded simultaneous AMI backfill)
uv run python -m simulators.outage_burst_bench.cli --preset full-burst --output-json /tmp/outage_burst_report.json

# Temporal Replay Non-Determinism CI Gate (all 11 golden Energy workflow histories)
uv run python -m simulators.replay_gate.cli --history-dir simulators/fixtures/temporal_histories --require-all-workflows
```
