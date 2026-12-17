import {
  WorkflowCategory,
  type WorkflowCategoryValue,
  WorkflowExecutionStatus,
  type WorkflowExecutionStatusValue,
  WorkflowTriggerKind,
  type WorkflowTriggerKindValue,
} from '../../../domain';

export const ALL_WORKFLOW_FILTER = '__ALL__';

export const WORKFLOW_STATUS_VALUES: readonly WorkflowExecutionStatusValue[] = [
  WorkflowExecutionStatus.RUNNING,
  WorkflowExecutionStatus.COMPLETED,
  WorkflowExecutionStatus.FAILED,
  WorkflowExecutionStatus.CANCELED,
  WorkflowExecutionStatus.TERMINATED,
  WorkflowExecutionStatus.CONTINUED_AS_NEW,
  WorkflowExecutionStatus.TIMED_OUT,
  WorkflowExecutionStatus.UNKNOWN,
];

export const CATEGORY_FILTER_OPTIONS: readonly {
  readonly value: string;
  readonly label: string;
}[] = [
  { value: ALL_WORKFLOW_FILTER, label: 'All' },
  { value: WorkflowCategory.BUSINESS, label: 'Business Workflows' },
  { value: WorkflowCategory.CONNECTION_SYNC, label: 'Connection Syncs' },
  { value: WorkflowCategory.SYSTEM, label: 'System & Replay' },
];

export function parseWorkflowStatusFilter(value: string): WorkflowExecutionStatusValue | undefined {
  if (value === ALL_WORKFLOW_FILTER) return undefined;
  return WORKFLOW_STATUS_VALUES.find((status) => status === value);
}

export function parseWorkflowCategoryFilter(value: string): WorkflowCategoryValue | undefined {
  if (value === ALL_WORKFLOW_FILTER) return undefined;
  return Object.values(WorkflowCategory).find((cat) => cat === value);
}

export function formatCategoryLabel(category: WorkflowCategoryValue | undefined): string {
  switch (category) {
    case WorkflowCategory.BUSINESS:
      return 'Business';
    case WorkflowCategory.CONNECTION_SYNC:
      return 'Connection Sync';
    case WorkflowCategory.SYSTEM:
      return 'System';
    default:
      return 'Workflow';
  }
}

export function formatTriggerKindLabel(kind: WorkflowTriggerKindValue): string {
  switch (kind) {
    case WorkflowTriggerKind.STREAM:
      return 'Stream';
    case WorkflowTriggerKind.SCHEDULED:
      return 'Scheduled';
    case WorkflowTriggerKind.MANUAL:
      return 'On-Demand';
    case WorkflowTriggerKind.WEBHOOK:
      return 'Webhook';
    case WorkflowTriggerKind.EVENT:
      return 'Event';
  }
}
