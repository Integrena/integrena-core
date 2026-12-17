# 04 — Temporal Durable Workflows, Kafka Storm Bulkheads & Reference Python Flows

**Parent Plan:** [00_master_architecture_plan.md](./00_master_architecture_plan.md)  
**Packages:** `platform/temporal` & `platform/pubsub` (100% domain-agnostic platform engines) + `solutions/energy/workflows` (`energy_workflows`) + `apps/worker` (`worker` unified CLI & stream bridge) + `utility-<customer>/src/*/flows/` (Customer Solution Engineer customizations)

---

## 1. Workload-Tier Execution Pools & Physical Isolation (`platform/temporal`)

To guarantee that a 500M-row historical billing backfill **never** degrades a hurricane *"Last Gasp"* outage alert, Temporal execution pools are defined domain-agnostically in `platform/temporal` (`WorkflowTaskQueue` + `egress_task_queue()`) by **SLA and resource profile** — never by business event names — and run via one unified worker CLI (`python -m worker.main`):

### Broker-Agnostic Pub/Sub (`platform/pubsub`) + Pluggable `BrokerTransportRegistry`
Application workflows and storm workers depend **strictly** on broker-agnostic ports (`MessagePublisherPort`, `BatchConsumerPort`, `ConsumerManagerPort`) — never on Kafka or cloud SDK types:
* **`platform/pubsub` Core (100% Cloud-SDK-Free):** Ships `BrokerTransportRegistry` (dynamic URI-scheme routing), the open **Apache Kafka wire-protocol adapter (`kafka://`)** built on **`confluent-kafka` (`librdkafka`)** supporting `PLAINTEXT`, `SSL`/mTLS, and `SASL_SSL` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER`) — covering **AWS MSK, Azure Event Hubs, GCP Managed Kafka, Confluent Cloud, Redpanda, and Air-Gapped On-Prem Strimzi** with one high-throughput C-backed adapter — plus **`memory://`** for deterministic unit tests.
* **Optional Cloud-Native / Alternative Broker Plugins (On-Demand):** When a specific utility mandates AWS SQS/SNS (`sqs://`), GCP Pub/Sub (`gcp-pubsub://`), or RabbitMQ/Azure Service Bus (`amqp://`), a thin optional adapter package (`pubsub-aws`, `pubsub-gcp`, `pubsub-amqp`) registers itself into `BrokerTransportRegistry` at startup. Air-gapped and open-protocol OCI images never install cloud vendor SDKs, keeping Trivy CVE and NERC-CIP audit surfaces minimal.

| Execution Pool / CLI Role | Event Stream / Purpose | Temporal Task Queue | K8s Pod Sizing Profile | SLA / Priority |
| :--- | :--- | :--- | :--- | :--- |
| **1. `critical` tier (`python -m worker.main --tier critical`)** + Kafka stream (`python -m worker.stream_bridge`) | `energy.outages.realtime` micro-batch consumer + urgent escalation sweeps | `critical` | Low RAM (1–2 GB), high horizontal auto-scale (2→30 pods on lag) | **<1–5 sec P99** strict-SLA life-safety & urgent workflows |
| **2. `default` tier (`python -m worker.main --tier default`)** | General-purpose workflows (entity syncs, replays, service/work orders, meter assets, orchestration roots) | `default` | Medium CPU/RAM (2 vCPU / 4 GB RAM) | Low-latency interactive workflows |
| **3. `batch` tier (`python -m worker.main --tier batch`)** | High-RAM throughput deliveries (Silver Parquet to MDM, bulk backfills) | `batch` | High CPU/RAM (4 vCPU / 8–16 GB RAM) | Minute-scale throughput (1B rows/day) |
| **4. Dedicated Egress (`python -m worker.main --egress <slug> --max-rps <rps>`)** | Rate-limited outbound fan-out per external API/connection | `egress.<connection_slug>` | Lightweight pods with server-side `max_task_queue_activities_per_second` | Strict per-endpoint rate-limit isolation |
| **Local Dev (`pnpm dev` / `pnpm --filter @integrena/worker dev`)** | Single combined local process (`--tier all`) | `critical`, `default`, `batch`, + manifest `egress.*` | Single developer terminal | Zero multi-terminal worker juggling |

> **Config-Driven Per-Connection Rate Limiting:** Rather than hardcoding vendor enums or speed limits in code, any high-fanout external system gets a dynamic `egress.<connection_slug>` queue whose `max_task_queue_activities_per_second` is configured in `connectors-manifest.json` (`max_rps`) or `--max-rps`. Throttling a 10 req/s endpoint has **zero impact** on 100 req/s endpoints or `default` workflows.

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
    participant SFTP as SFTPGo -> Object Storage Bronze
    participant AMI as AmiBatchIngestWorkflow<br/>(Polars -> Silver Iceberg)
    participant Kafka as MDM Kafka / Object Storage Claim-Check

    MDM->>Parent: Start extract(correlation_id, meter_serials_uri[50k], Jan 1..Jan 7)
    Parent->>PG: Activity: resolve_and_plan_hes_slices(cmd)
    Note over Parent,PG: Auto-splits: 30k Landis+Gyr, 15k Itron, 5k ZONOS
    par Spawn 1 Child Workflow per HES Vendor (caps event history cleanly)
        Parent->>Child: HesVendorExtractChildWorkflow(hes=landis_gyr, 7 daily slices)
        Parent->>Child: HesVendorExtractChildWorkflow(hes=itron, 7 daily slices)
        Parent->>Child: HesVendorExtractChildWorkflow(hes=zonos, 7 daily slices)
    end
    Child->>HES: Dispatch slices on egress.<connection_slug> Task Queue (config-driven rate limit)
    Note over Child: Parks durably waiting on @workflow.signal<br/>Ops UI calls @workflow.query -> "19/21 slices delivered"
    HES-->>SFTP: Async HES drops CMEP / MultiSpeak XML / ZONOS JSON hours later
    SFTP->>AMI: Object Storage Bronze -> Polars Silver Iceberg + Quarantine
    AMI->>AMI: 3-Tier Correlation Resolver:<br/>(1) Explicit correlation_id in header/path<br/>(2) Open extraction_slices half-open window match<br/>(3) Unsolicited scheduled drop -> Deliver directly to MDM!
    AMI->>Child: Signal slice_batch_ready(slice_id, batch_id, silver_uri)
    alt delivery_mode == STREAMING (default)
        Child->>Kafka: Stream Silver batch immediately to MDM on batch tier
    else delivery_mode == CONSOLIDATED
        Child->>Parent: Return ready (undelivered) slice metadata after vendor SLA
        Parent->>Kafka: Parent evaluates PartialSlaPolicy & delivers consolidated batches on batch tier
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
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=2),
        )

        # 2. Launch 1 isolated Child Workflow per HES vendor in parallel
        child_tasks = [
            workflow.execute_child_workflow(
                HesVendorExtractChildWorkflow.run,
                HesVendorExtractInput(
                    parent_workflow_id=workflow.info().workflow_id,
                    correlation_id=cmd.correlation_id,
                    requested_by_system=cmd.requested_by_system,
                    hes_vendor=group.hes_vendor,
                    slices=group.slices,
                    delivery_mode=cmd.delivery_mode,
                    sla_timeout_hours=cmd.sla_timeout_hours,
                ),
                id=f"{cmd.correlation_id}:hes:{group.hes_vendor.value}",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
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
    participant PG as PostgreSQL 16 (meter_events)
    participant OMS as Utility OMS / Grid Ops
    participant Sweep as Temporal Escalation Sweep<br/>(Every 2 min + Feeder Grouping)

    HES->>Kafka: 500K "Last Gasp" meter events in 2 min (key=meter_serial)
    Kafka->>Storm: Poll micro-batch of 1,000 events
    Storm->>PG: Bulk INSERT ... ON CONFLICT DO UPDATE (single round-trip, ~15ms)
    Storm->>OMS: Publish outage alerts immediately (<1s end-to-end SLA!)
    Note over Storm,OMS: Zero per-meter Temporal workflow starts on storm hot path!
    loop Every 2 minutes (Temporal Schedule)
        Sweep->>PG: Atomic CTE SKIP LOCKED: OPEN -> ESCALATING (with lease expiry)
        Sweep->>OMS: Escalate Feeder / Transformer / Single-Meter P1 alerts (per-chunk digest key)
        Sweep->>PG: Confirm ESCALATED on success; release_escalation_claim (-> OPEN) on failure
    end
```

```python
# Hot Burst Worker (runs outside per-meter Temporal workflows for <1s SLA)
async def process_outage_microbatch(
    events: Sequence[InboundMeterEvent],
    meter_asset_repo: MeterAssetRepositoryPort,
    meter_event_repo: MeterEventRepositoryPort,
    oms: OmsPublisherPort,
) -> None:
    """Absorbs 500K Last-Gasp events/2min via topology lookup + single bulk DB upsert + batched OMS alert."""
    topo_by_serial = await meter_asset_repo.get_current_topology_by_serials(
        [e.meter_serial for e in events]
    )
    records = [MeterEvent.from_inbound(attach_topology(e, topo_by_serial)).unwrap() for e in events]
    persisted = (await meter_event_repo.bulk_upsert(records)).unwrap()  # Single PG upsert into meter_events
    await oms.publish_outages(persisted, idempotency_key=...)            # Immediate <1s OMS notification


# Scheduled Escalation Sweep (Temporal Schedule every 2 min — zero 500K sleeping timers!)
@activity.defn(name=ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES)
async def sweep_overdue_open_outages(cmd: OutageEscalationSweepInput) -> OutageEscalationChunkResult:
    """Two-phase lease sweep: OPEN -> ESCALATING -> OMS publish -> ESCALATED (or release -> OPEN)."""
    claimed = (
        await meter_event_repo.claim_overdue_open_events(
            older_than_utc=now_utc - timedelta(seconds=cmd.escalation_threshold_seconds),
            escalation_workflow_id=workflow_id,
            now_utc=now_utc,
            lease_expires_at_utc=now_utc + timedelta(seconds=cmd.lease_seconds),
            event_category=MeterEventCategory.OUTAGE,
            limit=cmd.batch_limit,
        )
    ).unwrap()
    for group in group_by_feeder_or_transformer(claimed):
        pub_res = await oms_publisher.publish_outages(group, idempotency_key=...)
        if pub_res.is_ok:
            await meter_event_repo.confirm_escalated(
                event_ids=[e.id for e in group],
                escalation_workflow_id=workflow_id,
                escalated_at_utc=now_utc,
            )
        else:
            await meter_event_repo.release_escalation_claim(
                event_ids=[e.id for e in group],
                escalation_workflow_id=workflow_id,
            )
```

---

## 5. Reference Flow #3 — Explicit ERP / CIS Transactional Sync Workflows (`ServiceOrderSyncWorkflow`, `WorkOrderSyncWorkflow`, `MeterAssetSyncWorkflow`)

* Modeled as **three dedicated, strongly-typed DDD workflows** in `solutions/energy/workflows/src/energy_workflows/workflows/` (`ServiceOrderSyncWorkflow`, `WorkOrderSyncWorkflow`, `MeterAssetSyncWorkflow`) — zero generic `entity_type` string switches — running on `commands-erp`.
* Checks `delivery_ledger` by deterministic `idempotency_key` before sending — guaranteeing **at-most-once side effects** even under Temporal activity retries.
* On HTTP `429 Too Many Requests` / `503 Service Unavailable`, connectors return typed `DomainError(retryable=True, retry_after_seconds=...)` mapped to Temporal's `next_retry_delay`, respecting SAP IS-U's exact `Retry-After` window with zero wasted attempts.
* If a child entity (e.g., `ServiceOrder`, `WorkOrder`, or `MeterAsset`) arrives before its parent GEM crosswalk link exists, the workflow awaits a `parent_entity_linked` Temporal Signal (validating `parent_canonical_id` and `target_system`) with bounded timeout rather than failing prematurely to DLQ.
