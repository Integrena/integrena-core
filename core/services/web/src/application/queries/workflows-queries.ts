import { type PlatformResultQueryView } from '@integrena/ui/network';
import {
  type WorkflowCatalogItem,
  type WorkflowExecutionDetail,
  type WorkflowExecutionPage,
  WorkflowExecutionStatus,
  type WorkflowSchedulePage,
} from '../../domain';
import type { ListSchedulesParams, ListWorkflowsParams } from '../../ports';
import { opsQueryKeys } from '../query-keys';
import {
  ACTIVE_WORKFLOW_POLL_MS,
  useScopedResultQuery,
  WORKFLOW_LIST_POLL_MS,
} from './_helpers';

export function useWorkflowCatalog(): PlatformResultQueryView<readonly WorkflowCatalogItem[]> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.workflowCatalog,
    queryFn: (repo, signal) => repo.listWorkflowCatalog(signal),
    staleMs: 30_000,
  });
}

export function useWorkflows(
  params?: ListWorkflowsParams,
  options?: { readonly autoRefresh?: boolean },
): PlatformResultQueryView<WorkflowExecutionPage> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) => opsQueryKeys.workflows(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listWorkflows(params, signal),
    staleMs: 5_000,
    keepPrevious: true,
    refetchInterval: options?.autoRefresh ? WORKFLOW_LIST_POLL_MS : false,
  });
}

export function useWorkflowDetail(
  workflowId: string,
  runId?: string,
): PlatformResultQueryView<WorkflowExecutionDetail> {
  const trimmed = workflowId.trim();
  return useScopedResultQuery({
    enabled: trimmed.length > 0,
    queryKey: (orgUnitId, subject) =>
      opsQueryKeys.workflowDetail(orgUnitId, subject, trimmed, runId),
    queryFn: (repo, signal) => repo.getWorkflowDetail(trimmed, runId, signal),
    staleMs: 5_000,
    refetchInterval: (data) =>
      data?.ok && data.value.summary.status === WorkflowExecutionStatus.RUNNING
        ? ACTIVE_WORKFLOW_POLL_MS
        : false,
  });
}

export function useWorkflowSchedules(
  params?: ListSchedulesParams,
): PlatformResultQueryView<WorkflowSchedulePage> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) => opsQueryKeys.workflowSchedules(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listWorkflowSchedules(params, signal),
    staleMs: 10_000,
    keepPrevious: true,
  });
}
