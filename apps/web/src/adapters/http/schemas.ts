import { z } from 'zod';
import {
  BatchStatus,
  CertExpiryStatus,
  CircuitBreakerState,
  DeliveryStatus,
  DiagnosisSeverity,
  ExtractionJobStatus,
  ExtractionSliceStatus,
  OutageSeverity,
  OutageStatus,
  ReplayStage,
  ReplayStatus,
  ReplayTargetType,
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

const OutageSeveritySchema = z.enum([
  OutageSeverity.SINGLE_METER,
  OutageSeverity.TRANSFORMER,
  OutageSeverity.FEEDER,
]);

const OutageStatusSchema = z.enum([
  OutageStatus.OPEN,
  OutageStatus.ESCALATING,
  OutageStatus.ESCALATED,
  OutageStatus.RESTORED,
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
  open_outages: z.number(),
  escalated_outages: z.number(),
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

export const OutageItemWireSchema = z.object({
  id: z.string(),
  external_outage_id: z.string(),
  meter_serial: z.string(),
  hes_vendor: z.string(),
  severity: OutageSeveritySchema,
  status: OutageStatusSchema,
  service_point_id: z.string().nullable(),
  transformer_id: z.string().nullable(),
  feeder_id: z.string().nullable(),
  escalation_group_workflow_id: z.string().nullable(),
  detected_at_utc: z.string(),
  escalated_at_utc: z.string().nullable(),
  restored_at_utc: z.string().nullable(),
});

export const OutagesListWireSchema = z.object({
  items: z.array(OutageItemWireSchema),
  total_count: z.number(),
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
  hes_vendor: z.string(),
  hes_endpoint_key: z.string(),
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
  outage_ids: z.array(z.string()),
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

export const ConnectionsHealthWireSchema = z.object({
  items: z.array(ConnectionHealthItemWireSchema),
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
