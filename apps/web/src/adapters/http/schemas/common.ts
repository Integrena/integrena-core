import { z } from 'zod';
import {
  BatchStatus,
  CanonicalSyncEntityType,
  DeliveryStatus,
  ExtractionJobStatus,
  ExtractionSliceStatus,
  ReplayStage,
  ReplayStatus,
  ReplayTargetType,
} from '../../../domain';

export const BatchStatusSchema = z.enum([
  BatchStatus.RECEIVED,
  BatchStatus.PROCESSING,
  BatchStatus.NORMALIZED,
  BatchStatus.DELIVERED,
  BatchStatus.FAILED,
]);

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

export const ExtractionJobStatusSchema = z.enum([
  ExtractionJobStatus.RUNNING,
  ExtractionJobStatus.COMPLETED,
  ExtractionJobStatus.PARTIAL_SLA,
  ExtractionJobStatus.FAILED,
]);

export const ExtractionSliceStatusSchema = z.enum([
  ExtractionSliceStatus.PENDING,
  ExtractionSliceStatus.DISPATCHED,
  ExtractionSliceStatus.RECEIVED,
  ExtractionSliceStatus.DELIVERED,
  ExtractionSliceStatus.FAILED,
]);

export const DeliveryStatusSchema = z.enum([
  DeliveryStatus.IN_FLIGHT,
  DeliveryStatus.DELIVERED,
  DeliveryStatus.RETRYING,
  DeliveryStatus.FAILED,
]);

export const ReplayStageSchema = z.enum([
  ReplayStage.STAGE_0_SOURCE_REFETCH,
  ReplayStage.STAGE_1_BRONZE_RAW,
  ReplayStage.STAGE_2_QUARANTINE,
  ReplayStage.STAGE_3_SILVER_EGRESS,
]);

export const ReplayTargetTypeSchema = z.enum([
  ReplayTargetType.BATCH,
  ReplayTargetType.SLICE,
  ReplayTargetType.METER,
  ReplayTargetType.RECORD,
]);

export const ReplayStatusSchema = z.enum([
  ReplayStatus.INITIATED,
  ReplayStatus.IN_FLIGHT,
  ReplayStatus.COMPLETED,
  ReplayStatus.FAILED,
]);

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
