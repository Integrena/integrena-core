# 04 — Temporal Durable Workflows, Kafka Storm Bulkheads & Reference Python Flows

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Packages:** `platform/temporal` & `platform/pubsub` (Phase 3 single-capability platform libraries) + `platform/database` & `utility-<customer>/src/*/flows/` (Plain Python workflows)

---

## 1. Physical Bulkhead Architecture (3 Independent Worker Pools)

To guarantee that a 500M-row historical billing backfill **never** degrades a hurricane *"Last Gasp"* outage alert, every Utility Cell deploys **3 physically isolated worker pools** backed by dedicated Kafka topics and Temporal Task Queues:

| Bulkhead Pool | Kafka Topic(s) | Temporal Task Queue(s) | K8s Pod Sizing Profile | SLA / Priority |
| :--- | :--- | :--- | :--- | :--- |
| **1. `storm-outage-worker`** | `energy.outages.realtime` (32+ partitions, key=`meter_serial`) | Micro-batch consumer (NO per-meter Temporal start); `storm-escalations` queue for Transformer/Feeder group workflows & escalation sweeps | Low RAM (1–2 GB), high horizontal auto-scale (2→30 tasks on Kafka lag) | **<1–5 sec P99** even during 500K-event / 2-min storm bursts |
| **2. `ami-bulk-worker`** | `energy.ami.batch_ready` | `ami-bulk` | High CPU/RAM (4 vCPU / 8–16 GB RAM for Polars + PyArrow streaming) | Minute-scale throughput (1B rows/day) |
| **3. `command-erp-worker`** | `energy.commands.inbound`, `energy.master_data` | `commands-erp`, `hes-landis`, `hes-itron`, `hes-siemens`, `hes-zonos` | Medium CPU/RAM (2 vCPU / 4 GB RAM); **per-HES Task Queue rate limits** (`max_task_queue_activities_per_second`) | Strict rate-limit isolation per HES/ERP |

> **Per-HES Rate Limiting Built Into Temporal:** Because each HES gets its own Temporal Task Queue (`hes-landis`, `hes-itron`, `hes-siemens`), if Itron's SOAP gateway only tolerates 10 requests/sec, setting `max_task_queue_activities_per_second=10` on `hes-itron` throttles Itron cleanly with **zero impact** on Landis+Gyr running at 100 requests/sec.

---

## 2. Temporal Payload, History-Limit & Determinism Laws

1. **Claim-Check Law (2 MB Temporal Limit):** Never pass raw or normalized interval arrays inside Temporal Workflow/Activity inputs or outputs. Pass **only** lightweight typed DTOs carrying S3/Iceberg references (`bronze_s3_uri`, `iceberg_snapshot_id`, `batch_id`, row counts).
2. **History-Size Guard (50K Event Limit):** Large multi-HES extractions (e.g., 90 days × 4 HES × meter chunks) MUST fan out via **per-HES Child Workflows** (`HesVendorExtractChildWorkflow`) — capping every workflow execution to <5,000 history events, with `workflow.continue_as_new()` guards for long-running maintenance loops.
3. **Zero-Downtime Workflow Versioning:** Because extraction workflows stay open for hours, all workflow changes MUST use `workflow.patched("patch-id")` or Temporal Worker Versioning, verified by CI `Replayer` tests.
4. **Plain Python Customer Flows:** Every utility writes readable, Git-versioned, pytest-tested Python workflows inside `utility-<customer>/src/*/flows/` — zero UI Stitch abstractions, zero raw dict bags.

---

## 3. Reference Flow #1 — MDM Historical Interval Extract (Multi-HES Scatter-Gather + 3-Tier Correlation)

### End-to-End Sequence

```mermaid
sequenceDiagram
    participant MDM as Oracle MDM / SAP
    participant Parent as MdmHesExtractWorkflow<br/>(Parent Orchestrator)
    participant Child as HesVendorExtractChildWorkflow<br/>(1 Child per HES — History Guard!)
    participant PG as PostgreSQL<br/>(SCD-2 meter_assets + slices)
    participant HES as Landis / Itron / ZONOS / Siemens<br/>(Per-HES Rate-Limited Queues)
    participant SFTP as AWS Transfer SFTP -> S3 Bronze
    participant AMI as AmiBatchIngestWorkflow<br/>(Polars -> Silver Iceberg)
    participant Kafka as MDM Kafka / S3 Claim-Check

    MDM->>Parent: Start extract(correlation_id, meter_ids[50k], Jan 1..Jan 7)
    Parent->>PG: Activity: resolve_meters_by_hes(meter_ids, range)
    Note over Parent,PG: Auto-splits: 30k Landis, 15k Itron, 5k ZONOS
    par Spawn 1 Child Workflow per HES Vendor (caps event history cleanly)
        Parent->>Child: HesVendorExtractChildWorkflow(hes=landis, 7 daily slices)
        Parent->>Child: HesVendorExtractChildWorkflow(hes=itron, 7 daily slices)
        Parent->>Child: HesVendorExtractChildWorkflow(hes=zonos, 7 daily slices)
    end
    Child->>HES: Dispatch slices on hes-<vendor> Task Queue (per-HES rate limit)
    Note over Child: Parks durably waiting on @workflow.signal<br/>Ops UI calls @workflow.query -> "19/21 slices delivered"
    HES-->>SFTP: Async HES drops CMEP / MultiSpeak XML / ZONOS JSON hours later
    SFTP->>AMI: S3 Bronze -> Polars Silver Iceberg + Quarantine
    AMI->>AMI: 3-Tier Correlation Resolver:<br/>(1) Explicit correlation_id in header/path<br/>(2) Open extraction_slices window+meter match<br/>(3) Unsolicited scheduled drop -> Deliver directly to MDM!
    AMI->>Child: Signal slice_batch_ready(slice_id, batch_id, iceberg_snapshot_id)
    alt delivery_mode == STREAMING (default)
        Child->>Kafka: Stream Silver batch immediately to MDM Kafka (or S3 >10MB)
    else delivery_mode == CONSOLIDATED
        Child->>Child: Wait for all vendor slices -> Parent merges via DuckDB/Iceberg
    end
```

### Reference Plain Python Implementation (`flows/mdm_hes_extract.py`)

```python
@workflow.defn
class MdmHesExtractWorkflow:
    """Parent orchestrator spawning 1 isolated Child Workflow per HES vendor (prevents 50K history limit)."""

    def __init__(self) -> None:
        self._hes_progress: dict[str, HesVendorProgress] = {}

    @workflow.query
    def progress(self) -> ExtractJobProgress:
        """Queried live by Energy Ops Cockpit ('19/21 slices complete')."""
        return ExtractJobProgress.aggregate(self._hes_progress)

    @workflow.signal
    def hes_progress_updated(self, update: HesVendorProgress) -> None:
        self._hes_progress[update.hes_vendor.value] = update

    @workflow.run
    async def run(self, cmd: MdmExtractCommand) -> ExtractJobSummary:
        # 1. Auto-split meter list by SCD-2 Meter-to-HES Asset Directory
        plan: MultiHesSlicePlan = await workflow.execute_activity(
            resolve_and_plan_hes_slices,
            cmd,
            task_queue="commands-erp",
            start_to_close_timeout=timedelta(minutes=2),
        )

        # 2. Launch 1 isolated Child Workflow per HES vendor in parallel
        child_tasks = [
            workflow.execute_child_workflow(
                HesVendorExtractChildWorkflow.run,
                HesVendorExtractInput(
                    parent_workflow_id=workflow.info().workflow_id,
                    correlation_id=cmd.correlation_id,
                    hes_vendor=group.hes_vendor,
                    slices=group.slices,
                    delivery_mode=cmd.delivery_mode,
                    sla_timeout_hours=cmd.sla_timeout_hours,
                ),
                id=f"{cmd.correlation_id}:hes:{group.hes_vendor.value}",
                task_queue="commands-erp",
            )
            for group in plan.vendor_groups
        ]
        vendor_results = await asyncio.gather(*child_tasks)
        return ExtractJobSummary.from_vendor_results(cmd.correlation_id, vendor_results)
```

---

## 4. Reference Flow #2 — Hurricane-Safe AMI Storm Outages (Zero Per-Meter Temporal Meltdown)

> **Critical Scale Law:** During a hurricane, **500,000 smart meters** fire *"Last Gasp"* within 120 seconds (~4,200 events/sec). Starting 500,000 individual Temporal workflows against PostgreSQL would saturate Temporal persistence and violate the <5s storm SLA. Therefore, the hot alert path runs **pure Kafka micro-batch → Postgres bulk upsert + OMS publish**, while Temporal handles **Feeder/Transformer-level grouping** and **scheduled escalation sweeps**.

```mermaid
sequenceDiagram
    participant HES as Smart Meters / HES
    participant Kafka as Kafka (energy.outages.realtime)
    participant Storm as storm-outage-worker<br/>(Micro-Batch: 1,000 events / 200ms)
    participant PG as PostgreSQL 16 (outages)
    participant OMS as Utility OMS / Grid Ops
    participant Sweep as Temporal Escalation Sweep<br/>(Every 2 min + Feeder Grouping)

    HES->>Kafka: 500K "Last Gasp" OutageEvents in 2 min (key=meter_serial)
    Kafka->>Storm: Poll micro-batch of 1,000 events
    Storm->>PG: Bulk INSERT ... ON CONFLICT DO UPDATE (single round-trip, ~15ms)
    Storm->>OMS: Publish outage alerts immediately (<1s end-to-end SLA!)
    Note over Storm,OMS: Zero per-meter Temporal workflow starts on storm hot path!
    loop Every 2 minutes (Temporal Schedule)
        Sweep->>PG: SELECT open outages past escalation threshold<br/>GROUP BY feeder_id/transformer_id LIMIT 500 FOR UPDATE SKIP LOCKED
        Sweep->>OMS: Escalate consolidated Feeder / Transformer / Single-Meter P1 alerts
    end
```

```python
# Hot Storm Worker (runs outside per-meter Temporal workflows for <1s storm SLA)
async def process_storm_outage_microbatch(
    events: Sequence[OutageEvent],
    repo: OutageRepositoryPort,
    oms: OmsPublisherPort,
) -> None:
    """Absorbs 500K Last-Gasp events/2min via single bulk DB upsert + batched OMS alert."""
    enriched = await repo.bulk_enrich_topology(events)   # Attaches transformer_id & feeder_id
    changed = await repo.bulk_upsert_outages(enriched)   # Single Postgres COPY / UNNEST upsert
    await oms.publish_batch(changed)                     # Immediate <1s OMS notification


# Scheduled Escalation Sweep (Temporal Schedule every 2 min — zero 500K sleeping timers!)
@activity.defn
async def sweep_overdue_open_outages(batch_limit: int = 500) -> int:
    """Escalates unresolved OPEN outages past SLA, grouped by Feeder/Transformer to avoid alert storms."""
    overdue_groups = await outage_repo.claim_overdue_grouped_by_feeder(limit=batch_limit)
    for group in overdue_groups:
        await oms_publisher.publish_escalation(group)
    return len(overdue_groups)
```

---

## 5. Reference Flow #3 — SAP IS-U / ERP Billing & Master Data Sync

* Triggered by Silver billing reads or `MeterAsset` change events on `commands-erp`.
* Checks `delivery_ledger` by deterministic `idempotency_key` before sending — guaranteeing **at-most-once side effects** even under Temporal activity retries.
* On HTTP `429 Too Many Requests`, the connector raises a typed `RetryableRateLimitError(retry_after=...)` mapped to Temporal's `next_retry_delay`, respecting SAP IS-U's exact `Retry-After` window with zero wasted attempts.
* If a child entity (e.g., billing read) arrives before its parent (`sap_equipment_id` on `meter_assets`), the workflow awaits a `meter_asset_linked` Temporal Signal (or bounded backoff) rather than failing to DLQ.
