# Golden Temporal Workflow History Fixtures (Append-Only)

This directory contains immutable, sanitized Temporal `WorkflowHistory` JSON snapshots for every
built-in Energy workflow in `solutions/energy/workflows` and platform notification workflow in `platform/notification`:

- `mdm_hes_extract_v1.json` (`energy.MdmHesExtractWorkflow`)
- `hes_vendor_extract_child_v1.json` (`energy.HesVendorExtractChildWorkflow`)
- `outage_batch_v1.json` (`energy.OutageBatchWorkflow`)
- `outage_escalation_sweep_v1.json` (`energy.OutageEscalationSweepWorkflow`)
- `service_order_sync_v1.json` (`energy.ServiceOrderSyncWorkflow`)
- `work_order_sync_v1.json` (`energy.WorkOrderSyncWorkflow`)
- `meter_asset_sync_v1.json` (`energy.MeterAssetSyncWorkflow`)
- `connection_entity_sync.json` (`energy.ConnectionEntitySyncWorkflow`)
- `remote_disconnect_batch_v1.json` (`energy.RemoteDisconnectBatchWorkflow`)
- `replay.json` (`energy.ReplayWorkflow`)
- `notification_dispatch.json` (`platform.NotificationDispatchWorkflow`)
- `critical_notification_dispatch.json` (`platform.CriticalNotificationDispatchWorkflow`)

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
