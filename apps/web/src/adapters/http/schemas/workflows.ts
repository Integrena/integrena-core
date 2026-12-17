import { z } from 'zod';
import {
  WorkflowCategory,
  WorkflowExecutionStatus,
  WorkflowTriggerKind,
} from '../../../domain';
import {
  LineageDeliverySummaryWireSchema,
  RecordRawEventLineageWireSchema,
} from './common';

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
  secondary_key: z.string().nullable().optional(),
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
