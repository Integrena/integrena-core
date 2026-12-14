# Golden Temporal Workflow History Fixtures (Append-Only)

This directory contains immutable, sanitized Temporal `WorkflowHistory` JSON snapshots for every
built-in Energy workflow in `solutions/energy`:

- `mdm_hes_extract_v1.json` (`MdmHesExtractWorkflow`)
- `hes_vendor_extract_child_v1.json` (`HesVendorExtractChildWorkflow`)
- `outage_batch_v1.json` (`OutageBatchWorkflow`)
- `outage_escalation_sweep_v1.json` (`OutageEscalationSweepWorkflow`)
- `service_order_sync_v1.json` (`ServiceOrderSyncWorkflow`)
- `work_order_sync_v1.json` (`WorkOrderSyncWorkflow`)
- `meter_asset_sync_v1.json` (`MeterAssetSyncWorkflow`)

## Policy (Non-Negotiable)

- **Never overwrite an existing `*_vN.json` history** to make a breaking workflow change pass CI.
- Wrap breaking workflow changes in `workflow.patched("<patch-id>")` (or Temporal Worker Versioning)
  so all existing archived histories continue to replay cleanly, then **append** a new `*_v{N+1}.json`
  fixture for the new execution path.
- Executed automatically on every PR by:
  ```bash
  uv run python -m simulators.replay_gate.cli \
    --history-dir simulators/fixtures/temporal_histories \
    --require-all-workflows
  ```
