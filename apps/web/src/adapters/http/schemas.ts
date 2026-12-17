import { z } from 'zod';
import {
  AlertCategory,
  BatchStatus,
  CalendarEventKind,
  CanonicalSyncEntityType,
  CertExpiryStatus,
  CircuitBreakerState,
  ConnectionAuthType,
  ConnectionCategory,
  ConnectionProtocol,
  ConnectionStatus,
  ConnectionTestStatus,
  DataEntityStorageTier,
  EntityColumnDataType,
  DeliveryStatus,
  DiagnosisSeverity,
  ExtractionJobStatus,
  ExtractionSliceStatus,
  NotificationChannel,
  NotificationDeliveryStatus,
  NotificationSeverity,
  PolicyFieldType,
  ReplayStage,
  ReplayStatus,
  ReplayTargetType,
  SyncFromWindow,
  SyncMode,
  SyncRunStatus,
  SyncStrategy,
  SyncTriggerType,
  WebhookDispatchMode,
  WebhookPayloadSemantic,
  WebhookVerificationStrategy,
  WorkflowCategory,
  WorkflowExecutionStatus,
  WorkflowTriggerKind,
} from '../../domain';

const BatchStatusSchema = z.enum([
  BatchStatus.RECEIVED,
  BatchStatus.PROCESSING,
  BatchStatus.NORMALIZED,
  BatchStatus.DELIVERED,
  BatchStatus.FAILED,
]);

const ExtractionJobStatusSchema = z.enum([
  ExtractionJobStatus.RUNNING,
  ExtractionJobStatus.COMPLETED,
  ExtractionJobStatus.PARTIAL_SLA,
  ExtractionJobStatus.FAILED,
]);

const ExtractionSliceStatusSchema = z.enum([
  ExtractionSliceStatus.PENDING,
  ExtractionSliceStatus.DISPATCHED,
  ExtractionSliceStatus.RECEIVED,
  ExtractionSliceStatus.DELIVERED,
  ExtractionSliceStatus.FAILED,
]);

const DeliveryStatusSchema = z.enum([
  DeliveryStatus.IN_FLIGHT,
  DeliveryStatus.DELIVERED,
  DeliveryStatus.RETRYING,
  DeliveryStatus.FAILED,
]);

const ReplayStageSchema = z.enum([
  ReplayStage.STAGE_0_SOURCE_REFETCH,
  ReplayStage.STAGE_1_BRONZE_RAW,
  ReplayStage.STAGE_2_QUARANTINE,
  ReplayStage.STAGE_3_SILVER_EGRESS,
]);

const ReplayTargetTypeSchema = z.enum([
  ReplayTargetType.BATCH,
  ReplayTargetType.SLICE,
  ReplayTargetType.METER,
  ReplayTargetType.RECORD,
]);

const ReplayStatusSchema = z.enum([
  ReplayStatus.INITIATED,
  ReplayStatus.IN_FLIGHT,
  ReplayStatus.COMPLETED,
  ReplayStatus.FAILED,
]);

export const HealthOverviewWireSchema = z.object({
  utility_id: z.string(),
  env: z.string(),
  interval_completeness_pct: z.number().nullable(),
  raw_rows_24h: z.number(),
  valid_rows_24h: z.number(),
  quarantined_rows_24h: z.number(),
  duplicate_rows_24h: z.number(),
  active_extraction_jobs: z.number(),
  open_meter_events: z.number(),
  escalated_meter_events: z.number(),
  failed_deliveries_24h: z.number(),
  computed_at_utc: z.string(),
});

export const PipelineStageNodeWireSchema = z.object({
  stage_id: z.string(),
  label: z.string(),
  kind: z.string(),
  processed_24h: z.number(),
  failed_24h: z.number(),
  lag_count: z.number(),
});

export const PipelineEdgeWireSchema = z.object({
  source_stage_id: z.string(),
  target_stage_id: z.string(),
});

export const PipelineSummaryWireSchema = z.object({
  pipeline_id: z.string(),
  name: z.string(),
  stages: z.array(PipelineStageNodeWireSchema),
  edges: z.array(PipelineEdgeWireSchema),
});

export const PipelinesListWireSchema = z.object({
  items: z.array(PipelineSummaryWireSchema),
});

export const BatchManifestWireSchema = z.object({
  id: z.string(),
  hes_vendor: z.string(),
  hes_endpoint_key: z.string(),
  correlation_id: z.string().nullable(),
  bronze_uri: z.string(),
  bronze_sha256: z.string(),
  bronze_bytes: z.number(),
  silver_uri: z.string().nullable(),
  quarantine_uri: z.string().nullable(),
  raw_row_count: z.number(),
  valid_row_count: z.number(),
  quarantined_row_count: z.number(),
  duplicate_row_count: z.number(),
  is_zero_loss_balanced: z.boolean(),
  status: BatchStatusSchema,
  received_at_utc: z.string(),
  normalized_at_utc: z.string().nullable(),
});

export const BatchesListWireSchema = z.object({
  items: z.array(BatchManifestWireSchema),
  total_count: z.number(),
});

export const RawSnippetWireSchema = z.object({
  batch_id: z.string(),
  bronze_uri: z.string(),
  bronze_sha256: z.string(),
  offset: z.number(),
  bytes_returned: z.number(),
  content_utf8: z.string(),
});

export const QuarantineRowWireSchema = z.object({
  meter_serial: z.string(),
  reason_code: z.string().min(1),
  remediation_hint: z.string(),
  interval_start_utc: z.string().nullable(),
  obis_code: z.string().nullable(),
  raw_value: z.string().nullable(),
  detail: z.string().nullable(),
  raw_byte_offset: z.number().nullable(),
  raw_byte_length: z.number().nullable(),
});

export const QuarantinePageWireSchema = z.object({
  batch_id: z.string(),
  total_count: z.number(),
  rows: z.array(QuarantineRowWireSchema),
});

export const ReprocessQuarantineWireSchema = z.object({
  batch_id: z.string(),
  quarantine_uri: z.string(),
  reprocess_workflow_id: z.string(),
  audit_log_id: z.string(),
});

export const ExtractionJobWireSchema = z.object({
  id: z.string(),
  correlation_id: z.string(),
  temporal_workflow_id: z.string(),
  requested_by_system: z.string(),
  range_start_utc: z.string(),
  range_end_utc: z.string(),
  delivery_mode: z.string(),
  total_slices: z.number(),
  completed_slices: z.number(),
  failed_slices: z.number(),
  status: ExtractionJobStatusSchema,
  created_at_utc: z.string(),
  completed_at_utc: z.string().nullable(),
});

export const ExtractionsListWireSchema = z.object({
  items: z.array(ExtractionJobWireSchema),
  total_count: z.number(),
});

export const ExtractionSliceWireSchema = z.object({
  id: z.string(),
  job_id: z.string(),
  hes_vendor: z.string(),
  hes_endpoint_key: z.string(),
  slice_start_utc: z.string(),
  slice_end_utc: z.string(),
  meter_count: z.number(),
  status: ExtractionSliceStatusSchema,
  batch_manifest_id: z.string().nullable(),
  last_error_code: z.string().nullable(),
  last_error_detail: z.string().nullable(),
  dispatched_at_utc: z.string().nullable(),
  completed_at_utc: z.string().nullable(),
});

export const LiveExtractionProgressWireSchema = z.object({
  correlation_id: z.string(),
  total_slices: z.number(),
  dispatched_slices: z.number(),
  completed_slices: z.number(),
  failed_slices: z.number(),
  timed_out_slices: z.number(),
});

export const ExtractionDetailWireSchema = z.object({
  job: ExtractionJobWireSchema,
  slices: z.array(ExtractionSliceWireSchema),
  live_progress: LiveExtractionProgressWireSchema.nullable(),
});

export const SliceReplayWireSchema = z.object({
  job_id: z.string(),
  slice_id: z.string(),
  replay_workflow_id: z.string(),
  audit_log_id: z.string(),
});

export const DeliveryLedgerWireSchema = z.object({
  id: z.string(),
  idempotency_key: z.string(),
  target_system: z.string(),
  transport: z.string(),
  source_ref_type: z.string(),
  source_ref_id: z.string(),
  correlation_id: z.string().nullable(),
  status: DeliveryStatusSchema,
  attempt_count: z.number(),
  http_status_code: z.number().nullable(),
  external_ack_id: z.string().nullable(),
  payload_sha256: z.string(),
  outbound_payload_uri: z.string().nullable(),
  error_code: z.string().nullable(),
  error_detail: z.string().nullable(),
  record_count: z.number(),
  created_at_utc: z.string(),
  delivered_at_utc: z.string().nullable(),
});

export const DeliveryDetailWireSchema = DeliveryLedgerWireSchema.extend({
  updated_at_utc: z.string().nullable().optional(),
  request_payload_json: z.record(z.string(), z.unknown()).nullable().optional(),
  response_payload_json: z.record(z.string(), z.unknown()).nullable().optional(),
  workflow_id: z.string().nullable().optional(),
});

export const DeliveriesListWireSchema = z.object({
  items: z.array(DeliveryLedgerWireSchema),
  total_count: z.number(),
});

export const DeliveryReplayWireSchema = z.object({
  delivery_id: z.string(),
  replay_id: z.string(),
  new_trace_id: z.string(),
  audit_log_id: z.string(),
  was_idempotency_hit: z.boolean(),
});

export const DiagnosisCardWireSchema = z.object({
  severity: z.enum([
    DiagnosisSeverity.ERROR,
    DiagnosisSeverity.WARNING,
    DiagnosisSeverity.INFO,
    DiagnosisSeverity.HEALTHY,
  ]),
  headline: z.string(),
  remediation_hint: z.string(),
});

export const MeterAssetSummaryWireSchema = z.object({
  id: z.string(),
  meter_serial: z.string(),
  hes_vendor: z.string().nullable(),
  hes_endpoint_key: z.string().nullable(),
  service_point_id: z.string().nullable(),
  transformer_id: z.string().nullable(),
  feeder_id: z.string().nullable(),
  status: z.string(),
});

export const LineageBatchSummaryWireSchema = z.object({
  id: z.string(),
  hes_vendor: z.string(),
  bronze_uri: z.string(),
  bronze_sha256: z.string(),
  silver_uri: z.string().nullable(),
  status: BatchStatusSchema,
  raw_row_count: z.number(),
  valid_row_count: z.number(),
  quarantined_row_count: z.number(),
});

export const LineageDeliverySummaryWireSchema = z.object({
  id: z.string(),
  target_system: z.string(),
  transport: z.string(),
  status: DeliveryStatusSchema,
  external_ack_id: z.string().nullable(),
  http_status_code: z.number().nullable(),
  error_code: z.string().nullable(),
  idempotency_key: z.string().nullable().optional(),
  source_ref_type: z.string().nullable().optional(),
  source_ref_id: z.string().nullable().optional(),
  correlation_id: z.string().nullable().optional(),
  attempt_count: z.number().nullable().optional(),
  record_count: z.number().nullable().optional(),
  payload_sha256: z.string().nullable().optional(),
  error_detail: z.string().nullable().optional(),
  outbound_payload_uri: z.string().nullable().optional(),
  request_payload_json: z.record(z.string(), z.unknown()).nullable().optional(),
  response_payload_json: z.record(z.string(), z.unknown()).nullable().optional(),
  created_at_utc: z.string().nullable().optional(),
  delivered_at_utc: z.string().nullable().optional(),
});

export const LineageTraceItemWireSchema = z.object({
  trace_id: z.string(),
  parent_trace_id: z.string().nullable(),
  original_trace_id: z.string().nullable(),
  correlation_id: z.string().nullable(),
  status: z.string(),
  primary_layer: z.string(),
  replay_count: z.number(),
  created_at: z.string().nullable(),
});

export const LineageSearchWireSchema = z.object({
  query: z.string(),
  diagnosis: DiagnosisCardWireSchema,
  meter_asset: MeterAssetSummaryWireSchema.nullable(),
  batches: z.array(LineageBatchSummaryWireSchema),
  extraction_job_id: z.string().nullable(),
  extraction_job_status: ExtractionJobStatusSchema.nullable(),
  deliveries: z.array(LineageDeliverySummaryWireSchema),
  meter_event_ids: z.array(z.string()),
  service_order_id: z.string().nullable(),
  work_order_id: z.string().nullable(),
  traces: z.array(LineageTraceItemWireSchema),
});

export const ConnectionHealthItemWireSchema = z.object({
  connection_id: z.string(),
  name: z.string(),
  vendor: z.string(),
  protocol: z.string(),
  endpoint_url: z.string(),
  reachable: z.boolean(),
  circuit_state: z.enum([
    CircuitBreakerState.CLOSED,
    CircuitBreakerState.HALF_OPEN,
    CircuitBreakerState.OPEN,
  ]),
  cert_status: z.enum([
    CertExpiryStatus.HEALTHY,
    CertExpiryStatus.WARNING,
    CertExpiryStatus.CRITICAL,
    CertExpiryStatus.EXPIRED,
    CertExpiryStatus.NOT_CONFIGURED,
    CertExpiryStatus.ERROR,
  ]),
  cert_expires_at_utc: z.string().nullable(),
  cert_days_remaining: z.number().nullable(),
  cert_subject: z.string().nullable(),
  detail: z.string().nullable(),
});

export const AuditLogItemWireSchema = z.object({
  id: z.string(),
  actor_subject: z.string(),
  action: z.string(),
  resource_type: z.string(),
  resource_id: z.string(),
  reason: z.string(),
  metadata: z.record(z.string(), z.string()),
  created_at_utc: z.string(),
});

export const AuditLogListWireSchema = z.object({
  items: z.array(AuditLogItemWireSchema),
  total_count: z.number(),
});

export const ReplayPreviewWireSchema = z.object({
  target_id: z.string(),
  target_type: ReplayTargetTypeSchema,
  target_stage: ReplayStageSchema,
  affected_entity_count: z.number(),
  total_record_count: z.number(),
  window_start_utc: z.string(),
  window_end_utc: z.string(),
  estimated_duration_seconds: z.number(),
  will_deliver_to_egress: z.boolean(),
  requires_idempotency_key: z.boolean(),
});

export const ReplayExecuteWireSchema = z.object({
  replay_id: z.string(),
  trace_id: z.string(),
  target_stage: ReplayStageSchema,
  target_type: ReplayTargetTypeSchema,
  target_id: z.string(),
  status: ReplayStatusSchema,
  initiated_at_utc: z.string(),
  audit_log_id: z.string(),
  was_idempotency_hit: z.boolean(),
});

export const EntityColumnDataTypeSchema = z.enum([
  EntityColumnDataType.STRING,
  EntityColumnDataType.NUMBER,
  EntityColumnDataType.INTEGER,
  EntityColumnDataType.BOOLEAN,
  EntityColumnDataType.TIMESTAMP,
  EntityColumnDataType.ENUM,
  EntityColumnDataType.BADGE,
]);

export const DataEntityStorageTierSchema = z.enum([
  DataEntityStorageTier.POSTGRES,
  DataEntityStorageTier.LAKEHOUSE_PARQUET,
]);

export const EntityColumnSchemaWireSchema = z.object({
  key: z.string(),
  label: z.string(),
  data_type: EntityColumnDataTypeSchema,
  primary: z.boolean(),
  pii: z.boolean(),
  filterable: z.boolean(),
  sortable: z.boolean(),
  hidden_by_default: z.boolean(),
});

export const CanonicalSyncEntityTypeSchema = z.enum([
  CanonicalSyncEntityType.CONSUMER,
  CanonicalSyncEntityType.PREMISE,
  CanonicalSyncEntityType.SERVICE_POINT,
  CanonicalSyncEntityType.METER_ASSET,
  CanonicalSyncEntityType.METER_HES_BINDING,
  CanonicalSyncEntityType.GRID_TOPOLOGY,
  CanonicalSyncEntityType.SERVICE_ORDER,
  CanonicalSyncEntityType.WORK_ORDER,
  CanonicalSyncEntityType.INTERVAL_READINGS,
]);

export const DataEntityCatalogItemWireSchema = z.object({
  entity_key: z.string(),
  label: z.string(),
  canonical_entity_type: z.string(),
  primary_key: z.string(),
  storage_tier: DataEntityStorageTierSchema,
  pii_protected: z.boolean(),
  total_count: z.number(),
  columns: z.array(EntityColumnSchemaWireSchema),
});

export const DataEntitiesCatalogWireSchema = z.object({
  entities: z.array(DataEntityCatalogItemWireSchema),
});

export const DataEntityRecordsWireSchema = z.object({
  entity_key: z.string(),
  label: z.string(),
  total_count: z.number(),
  limit: z.number(),
  offset: z.number(),
  pii_masked: z.boolean(),
  columns: z.array(EntityColumnSchemaWireSchema),
  rows: z.array(z.record(z.string(), z.unknown())),
});

export const RecordRawEventLineageWireSchema = z.object({
  id: z.string(),
  source_system: z.string(),
  event_type: z.string(),
  status: z.string(),
  payload_sha256: z.string(),
  payload_bytes: z.number(),
  bronze_uri: z.string().nullable(),
  correlation_id: z.string().nullable().optional(),
  http_status_code: z.number().nullable().optional(),
  request_payload_json: z.record(z.string(), z.unknown()).nullable().optional(),
  response_payload_json: z.record(z.string(), z.unknown()).nullable().optional(),
  received_at_utc: z.string(),
  processed_at_utc: z.string().nullable().optional(),
});

export const DataEntityRecordDetailWireSchema = z.object({
  entity_key: z.string(),
  record_id: z.string(),
  pii_masked: z.boolean(),
  columns: z.array(EntityColumnSchemaWireSchema),
  data: z.record(z.string(), z.unknown()),
  lineage: z.object({
    meter_serial: z.string().nullable().optional(),
    service_point_code: z.string().nullable(),
    account_number: z.string().nullable(),
    premise_code: z.string().nullable(),
    hes_vendor: z.string().nullable(),
    hes_endpoint_key: z.string().nullable(),
    hes_device_id: z.string().nullable(),
    substation_id: z.string().nullable(),
    feeder_id: z.string().nullable(),
    transformer_id: z.string().nullable(),
    raw_event: RecordRawEventLineageWireSchema.nullable(),
    batches: z.array(LineageBatchSummaryWireSchema),
    deliveries: z.array(LineageDeliverySummaryWireSchema),
    gem_entries: z.array(
      z.object({
        external_system: z.string(),
        external_id: z.string(),
        entity_type: z.string(),
      }),
    ),
    traces: z.array(LineageTraceItemWireSchema),
    workflow_id: z.string().nullable().optional(),
  }),
});

export const OrphanQualityCheckWireSchema = z.object({
  check_key: z.string(),
  label: z.string(),
  source_entity_key: z.string(),
  target_entity_key: z.string(),
  orphan_count: z.number(),
  sample_keys: z.array(z.string()),
});

export const OrphanQualityWireSchema = z.object({
  total_orphan_count: z.number(),
  checks: z.array(OrphanQualityCheckWireSchema),
});

const ConnectionCategorySchema = z.enum([
  ConnectionCategory.HES,
  ConnectionCategory.MDM,
  ConnectionCategory.ERP,
  ConnectionCategory.OMS,
  ConnectionCategory.GIS,
  ConnectionCategory.EAM,
  ConnectionCategory.MESSAGING,
  ConnectionCategory.GATEWAY,
  ConnectionCategory.GENERIC,
]);

const ConnectionProtocolSchema = z.enum([
  ConnectionProtocol.REST,
  ConnectionProtocol.SOAP,
  ConnectionProtocol.SFTP,
  ConnectionProtocol.WEBHOOK,
  ConnectionProtocol.KAFKA,
]);

const ConnectionAuthTypeSchema = z.enum([
  ConnectionAuthType.NONE,
  ConnectionAuthType.BASIC,
  ConnectionAuthType.BEARER_TOKEN,
  ConnectionAuthType.MTLS,
  ConnectionAuthType.OAUTH2_CC,
  ConnectionAuthType.API_KEY,
  ConnectionAuthType.HMAC,
  ConnectionAuthType.SASL_PLAINTEXT,
  ConnectionAuthType.SASL_SSL,
]);

const ConnectionStatusSchema = z.enum([
  ConnectionStatus.ACTIVE,
  ConnectionStatus.DISABLED,
  ConnectionStatus.ERROR,
]);

const ConnectionTestStatusSchema = z.enum([
  ConnectionTestStatus.HEALTHY,
  ConnectionTestStatus.UNREACHABLE,
  ConnectionTestStatus.CERT_ERROR,
]);

const SyncModeSchema = z.enum([SyncMode.MANUAL, SyncMode.SCHEDULED, SyncMode.WEBHOOK]);

const SyncStrategySchema = z.enum([SyncStrategy.INCREMENTAL, SyncStrategy.FULL_REFRESH]);

const SyncFromWindowSchema = z.enum([
  SyncFromWindow.ALL,
  SyncFromWindow.LAST_30D,
  SyncFromWindow.LAST_7D,
  SyncFromWindow.LAST_24H,
  SyncFromWindow.CUSTOM,
]);

const SyncTriggerTypeSchema = z.enum([
  SyncTriggerType.MANUAL,
  SyncTriggerType.SCHEDULED,
  SyncTriggerType.WEBHOOK,
]);

const SyncRunStatusSchema = z.enum([
  SyncRunStatus.QUEUED,
  SyncRunStatus.RUNNING,
  SyncRunStatus.COMPLETED,
  SyncRunStatus.PARTIAL,
  SyncRunStatus.FAILED,
  SyncRunStatus.CANCELED,
]);

export const ConnectorCatalogItemWireSchema = z.object({
  vendor: z.string(),
  name: z.string(),
  category: ConnectionCategorySchema,
  protocol: ConnectionProtocolSchema,
  description: z.string(),
  default_auth_type: ConnectionAuthTypeSchema,
  supports_discovery: z.boolean(),
  supports_webhooks: z.boolean(),
  sample_endpoint_url: z.string(),
});

export const ConnectorCatalogWireSchema = z.object({
  items: z.array(ConnectorCatalogItemWireSchema),
});

export const ConnectionSpecWireSchema = z.object({
  id: z.string(),
  slug: z.string(),
  name: z.string(),
  category: ConnectionCategorySchema,
  vendor: z.string(),
  protocol: ConnectionProtocolSchema,
  endpoint_url: z.string(),
  auth_type: ConnectionAuthTypeSchema,
  secret_ref: z.string().nullable(),
  mtls_cert_path: z.string().nullable(),
  status: ConnectionStatusSchema,
  public_config_json: z.record(z.string(), z.unknown()),
  last_tested_at_utc: z.string().nullable(),
  last_test_status: ConnectionTestStatusSchema.nullable(),
  created_at_utc: z.string(),
  updated_at_utc: z.string(),
});

export const ActiveConnectionCardWireSchema = z.object({
  connection: ConnectionSpecWireSchema,
  entity_count: z.number(),
  enabled_entity_count: z.number(),
  total_records_synced: z.number(),
  last_synced_at_utc: z.string().nullable(),
  health: ConnectionHealthItemWireSchema.nullable(),
});

export const ConnectionListWireSchema = z.object({
  items: z.array(ActiveConnectionCardWireSchema),
});

export const ConnectionEntityWireSchema = z.object({
  id: z.string(),
  connection_id: z.string(),
  source_entity_name: z.string(),
  canonical_entity_type: CanonicalSyncEntityTypeSchema,
  is_enabled: z.boolean(),
  sync_mode: SyncModeSchema,
  sync_strategy: SyncStrategySchema,
  sync_from: SyncFromWindowSchema,
  sync_from_at_utc: z.string().nullable(),
  schedule_interval: z.string().nullable(),
  temporal_schedule_id: z.string().nullable(),
  entity_schema: z.record(z.string(), z.unknown()),
  checkpoint_cursor: z.string().nullable(),
  total_records_synced: z.number(),
  last_synced_at_utc: z.string().nullable(),
  updated_at_utc: z.string(),
});

export const ConnectionEntitiesWireSchema = z.object({
  items: z.array(ConnectionEntityWireSchema),
});

export const StopEntitySyncWireSchema = z.object({
  entity: ConnectionEntityWireSchema,
  canceled_run_ids: z.array(z.string()),
  schedule_cleared: z.boolean(),
});

export const SyncRunWireSchema = z.object({
  id: z.string(),
  connection_entity_id: z.string(),
  trigger_type: SyncTriggerTypeSchema,
  sync_strategy: SyncStrategySchema,
  status: SyncRunStatusSchema,
  temporal_workflow_id: z.string().nullable(),
  correlation_id: z.string(),
  records_fetched: z.number(),
  records_synced: z.number(),
  records_failed: z.number(),
  error_detail: z.string().nullable(),
  started_at_utc: z.string(),
  completed_at_utc: z.string().nullable(),
});

export const SyncRunsListWireSchema = z.object({
  items: z.array(SyncRunWireSchema),
});

export const ConnectionDetailWireSchema = z.object({
  connection: ConnectionSpecWireSchema,
  entities: z.array(ConnectionEntityWireSchema),
  recent_runs: z.array(SyncRunWireSchema),
  health: ConnectionHealthItemWireSchema.nullable(),
});

export const ConnectionTestWireSchema = z.object({
  connection: ConnectionSpecWireSchema,
  status: ConnectionTestStatusSchema,
  detail: z.string(),
  tested_at_utc: z.string(),
});

export const DiscoverEntitiesWireSchema = z.object({
  connection_id: z.string(),
  items: z.array(
    z.object({
      name: z.string(),
      canonical_entity_type: CanonicalSyncEntityTypeSchema.nullable(),
      primary_key: z.string(),
      description: z.string(),
      fields: z.array(
        z.object({
          name: z.string(),
          field_type: z.string(),
          nullable: z.boolean(),
        }),
      ),
      already_selected: z.boolean(),
    }),
  ),
});

const WorkflowStatusSchema = z.enum([
  WorkflowExecutionStatus.RUNNING,
  WorkflowExecutionStatus.COMPLETED,
  WorkflowExecutionStatus.FAILED,
  WorkflowExecutionStatus.CANCELED,
  WorkflowExecutionStatus.TERMINATED,
  WorkflowExecutionStatus.CONTINUED_AS_NEW,
  WorkflowExecutionStatus.TIMED_OUT,
  WorkflowExecutionStatus.UNKNOWN,
]);

const WorkflowCategorySchema = z.enum([
  WorkflowCategory.BUSINESS,
  WorkflowCategory.CONNECTION_SYNC,
  WorkflowCategory.SYSTEM,
]);

const WorkflowTriggerKindSchema = z.enum([
  WorkflowTriggerKind.STREAM,
  WorkflowTriggerKind.SCHEDULED,
  WorkflowTriggerKind.MANUAL,
  WorkflowTriggerKind.WEBHOOK,
  WorkflowTriggerKind.EVENT,
]);

export const WorkflowSummaryWireSchema = z.object({
  workflow_id: z.string(),
  run_id: z.string(),
  workflow_type: z.string(),
  display_name: z.string().optional(),
  category: WorkflowCategorySchema.optional(),
  trigger_label: z.string().optional(),
  target_summary: z.string().nullable().optional(),
  status: WorkflowStatusSchema,
  task_queue: z.string(),
  start_time_utc: z.string().nullable(),
  close_time_utc: z.string().nullable(),
  execution_duration_ms: z.number().nullable(),
  history_length: z.number(),
});

export const WorkflowCatalogItemWireSchema = z.object({
  workflow_type: z.string(),
  display_name: z.string(),
  category: WorkflowCategorySchema,
  trigger_kind: WorkflowTriggerKindSchema,
  task_queue: z.string(),
  description: z.string(),
  latest_run_id: z.string().nullable().optional(),
  latest_run_status: WorkflowStatusSchema.nullable().optional(),
  latest_run_started_at_utc: z.string().nullable().optional(),
});

export const WorkflowCatalogListWireSchema = z.object({
  items: z.array(WorkflowCatalogItemWireSchema),
});

export const WorkflowListWireSchema = z.object({
  items: z.array(WorkflowSummaryWireSchema),
  next_page_token: z.string().nullable(),
});

export const WorkflowBatchRecordWireSchema = z.object({
  entity_key: z.string(),
  record_id: z.string(),
  display_key: z.string(),
  meter_serial: z.string().nullable().optional(),
  summary: z.string().nullable().optional(),
  status: z.string().nullable().optional(),
  delivery_status: z.string().nullable().optional(),
});

export const WorkflowDetailWireSchema = z.object({
  summary: WorkflowSummaryWireSchema,
  steps: z.array(
    z.object({
      event_id: z.number(),
      step_kind: z.string(),
      name: z.string(),
      status: z.string(),
      attempt: z.number(),
      timestamp_utc: z.string().nullable(),
      duration_ms: z.number().nullable(),
      error_message: z.string().nullable(),
    }),
  ),
  history_truncated: z.boolean(),
  total_history_length: z.number(),
  correlation_id: z.string().nullable().optional(),
  raw_event: RecordRawEventLineageWireSchema.nullable().optional(),
  deliveries: z.array(LineageDeliverySummaryWireSchema).optional(),
  batch_records: z.array(WorkflowBatchRecordWireSchema).optional(),
});

export const ScheduleListWireSchema = z.object({
  items: z.array(
    z.object({
      schedule_id: z.string(),
      workflow_type: z.string(),
      display_name: z.string().optional(),
      category: WorkflowCategorySchema.optional(),
      target_summary: z.string().nullable().optional(),
      paused: z.boolean(),
      notes: z.string().nullable(),
      cadence_label: z.string(),
      next_action_utc: z.string().nullable(),
      recent_action_count: z.number(),
    }),
  ),
  next_page_token: z.string().nullable(),
});

export const WorkflowActionWireSchema = z.object({
  status: z.string(),
  resource_id: z.string(),
  audit_log_id: z.string(),
});

const NotificationChannelSchema = z.enum([
  NotificationChannel.IN_APP,
  NotificationChannel.EMAIL,
  NotificationChannel.WEBHOOK,
  NotificationChannel.SLACK,
  NotificationChannel.TEAMS,
  NotificationChannel.PAGERDUTY,
  NotificationChannel.LOCAL_SINK,
]);

const NotificationSeveritySchema = z.enum([
  NotificationSeverity.INFO,
  NotificationSeverity.WARNING,
  NotificationSeverity.HIGH,
  NotificationSeverity.CRITICAL,
]);

const AlertCategorySchema = z.enum([
  AlertCategory.OUTAGE,
  AlertCategory.DATA_QUALITY,
  AlertCategory.SYNC,
  AlertCategory.REPLAY,
  AlertCategory.SECURITY,
  AlertCategory.SYSTEM,
]);

const NotificationDeliveryStatusSchema = z.enum([
  NotificationDeliveryStatus.PENDING,
  NotificationDeliveryStatus.DELIVERED,
  NotificationDeliveryStatus.FAILED,
]);

export const NotificationInboxListWireSchema = z.object({
  items: z.array(
    z.object({
      id: z.string(),
      event_type: z.string(),
      category: AlertCategorySchema,
      severity: NotificationSeveritySchema,
      title: z.string(),
      body: z.string(),
      dedup_key: z.string(),
      source_service: z.string(),
      correlation_id: z.string().nullable(),
      deep_link_path: z.string().nullable(),
      suppressed_count: z.number(),
      created_at: z.string(),
      is_read: z.boolean(),
      read_at: z.string().nullable(),
      acknowledged_at: z.string().nullable(),
    }),
  ),
  total: z.number(),
  unread_count: z.number(),
});

export const NotificationUnreadCountWireSchema = z.object({
  unread_count: z.number(),
});

export const NotificationDeliveryListWireSchema = z.object({
  items: z.array(
    z.object({
      id: z.string(),
      notification_id: z.string(),
      route_id: z.string().nullable(),
      route_name: z.string(),
      channel: NotificationChannelSchema,
      status: NotificationDeliveryStatusSchema,
      attempt_count: z.number(),
      http_status: z.number().nullable(),
      error_code: z.string().nullable(),
      error_message: z.string().nullable(),
      external_message_id: z.string().nullable(),
      last_attempt_at: z.string().nullable(),
      delivered_at: z.string().nullable(),
      created_at: z.string(),
    }),
  ),
  total: z.number(),
});

export const NotificationRouteWireSchema = z.object({
  id: z.string(),
  name: z.string(),
  event_type: z.string(),
  channel: NotificationChannelSchema,
  min_severity: NotificationSeveritySchema,
  target_audiences: z.array(z.string()),
  endpoint_url: z.string().nullable(),
  secret_ref: z.string().nullable(),
  has_secret_ref: z.boolean(),
  channel_config: z.record(z.string(), z.unknown()),
  cooldown_seconds: z.number(),
  non_suppressible: z.boolean(),
  enabled: z.boolean(),
  created_at: z.string().nullable(),
  updated_at: z.string().nullable(),
});

export const NotificationRouteListWireSchema = z.object({
  items: z.array(NotificationRouteWireSchema),
});

export const RetryNotificationDeliveryWireSchema = z.object({
  delivery_id: z.string(),
  workflow_id: z.string(),
  audit_log_id: z.string(),
});

export const SendTestNotificationWireSchema = z.object({
  workflow_id: z.string(),
  audit_log_id: z.string(),
});

export const NotificationPreferenceWireSchema = z.object({
  event_type: z.string(),
  channel: NotificationChannelSchema,
  enabled: z.boolean(),
  updated_at: z.string().nullable(),
});

export const NotificationPreferenceListWireSchema = z.object({
  items: z.array(NotificationPreferenceWireSchema),
});

const CalendarEventKindSchema = z.enum([
  CalendarEventKind.PUBLIC_HOLIDAY,
  CalendarEventKind.FESTIVAL,
  CalendarEventKind.WEATHER_MORATORIUM,
  CalendarEventKind.UTILITY_BLACKOUT,
]);

const PolicyFieldTypeSchema = z.enum([
  PolicyFieldType.STRING,
  PolicyFieldType.INTEGER,
  PolicyFieldType.BOOLEAN,
  PolicyFieldType.TIME_HHMM,
  PolicyFieldType.WEEKDAYS,
  PolicyFieldType.TIME_RANGES,
  PolicyFieldType.SELECT,
]);

export const PolicyFieldSpecWireSchema = z.object({
  key: z.string(),
  label: z.string(),
  field_type: PolicyFieldTypeSchema,
  section: z.string(),
  description: z.string(),
  required: z.boolean(),
  default_value: z.unknown().optional(),
  min_value: z.number().nullable(),
  max_value: z.number().nullable(),
  placeholder: z.string(),
  options: z.array(z.object({ value: z.string(), label: z.string() })),
});

export const PolicyTypeWireSchema = z.object({
  policy_type: z.string(),
  display_name: z.string(),
  description: z.string(),
  category: z.string(),
  default_config: z.record(z.string(), z.unknown()),
  fields: z.array(PolicyFieldSpecWireSchema),
});

export const PolicyTypeListWireSchema = z.object({
  items: z.array(PolicyTypeWireSchema),
});

export const PolicyWireSchema = z.object({
  id: z.string(),
  policy_key: z.string(),
  name: z.string(),
  policy_type: z.string(),
  description: z.string(),
  scope_json: z.record(z.string(), z.unknown()),
  config_json: z.record(z.string(), z.unknown()),
  version: z.number(),
  is_active: z.boolean(),
  updated_by: z.string(),
  created_at_utc: z.string(),
  updated_at_utc: z.string(),
});

export const PolicyListWireSchema = z.object({
  items: z.array(PolicyWireSchema),
});

export const DeletePolicyWireSchema = z.object({
  deleted: z.boolean(),
  policy_id: z.string(),
});

export const UtilityCalendarEventWireSchema = z.object({
  id: z.string(),
  event_date: z.string(),
  kind: CalendarEventKindSchema,
  name: z.string(),
  scope_feeder_id: z.string().nullable(),
  is_active: z.boolean(),
  created_at_utc: z.string(),
});

export const UtilityCalendarEventListWireSchema = z.object({
  items: z.array(UtilityCalendarEventWireSchema),
});

export const DeleteCalendarEventWireSchema = z.object({
  deleted: z.boolean(),
  event_id: z.string(),
});

const WebhookVerificationStrategySchema = z.enum([
  WebhookVerificationStrategy.HMAC_SHA256,
  WebhookVerificationStrategy.BEARER_TOKEN,
  WebhookVerificationStrategy.SHARED_HEADER_SECRET,
  WebhookVerificationStrategy.MUTUAL_TLS,
]);

const WebhookPayloadSemanticSchema = z.enum([
  WebhookPayloadSemantic.DATA,
  WebhookPayloadSemantic.COMMAND,
]);

const WebhookDispatchModeSchema = z.enum([
  WebhookDispatchMode.SYNC_ENTITY,
  WebhookDispatchMode.START_WORKFLOW,
  WebhookDispatchMode.SIGNAL_WORKFLOW,
]);

export const WebhookEventRouteWireSchema = z.object({
  id: z.string(),
  endpoint_id: z.string(),
  event_pattern: z.string(),
  payload_semantic: WebhookPayloadSemanticSchema,
  dispatch_mode: WebhookDispatchModeSchema,
  target_ref: z.string(),
  correlation_key_path: z.string().nullable(),
  priority: z.number(),
  is_active: z.boolean(),
  created_at_utc: z.string(),
});

export const WebhookEndpointWireSchema = z.object({
  id: z.string(),
  endpoint_slug: z.string(),
  ingress_path: z.string(),
  name: z.string(),
  description: z.string(),
  verification_strategy: WebhookVerificationStrategySchema,
  primary_secret_ref: z.string().nullable(),
  secondary_secret_ref: z.string().nullable(),
  allowed_mtls_subject: z.string().nullable(),
  secret_rotated_at_utc: z.string().nullable(),
  bound_connection_id: z.string().nullable(),
  is_active: z.boolean(),
  event_routes: z.array(WebhookEventRouteWireSchema),
  created_at_utc: z.string(),
  updated_at_utc: z.string(),
});

export const WebhookEndpointListWireSchema = z.object({
  items: z.array(WebhookEndpointWireSchema),
});
