import {
  type ApiProblem,
  type PlatformResultQueryView,
  projectPlatformResultQuery,
  type Result,
  resultQueryStaleTime,
} from '@integrena/ui/network';
import { type PlaceholderDataFunction, skipToken, useQuery } from '@tanstack/react-query';
import {
  type ActiveConnectionCard,
  type AuditLogItem,
  type BatchManifest,
  type ConnectionDetail,
  type ConnectorCatalogItem,
  type DataEntityCatalogItem,
  type DataEntityRecordDetail,
  type DataEntityRecordsPage,
  type DeliveryLedgerDetail,
  type DeliveryLedgerItem,
  type ExtractionJob,
  type ExtractionJobDetail,
  ExtractionJobStatus,
  type HealthOverview,
  type LineageSearchResult,
  type NotificationDeliveriesPage,
  type NotificationInboxPage,
  type NotificationPreferenceItem,
  type NotificationRouteItem,
  type OpsPage,
  type OrphanQualityReport,
  type PipelineSummary,
  type PolicyRecord,
  type PolicyTypeDescriptor,
  type QuarantinePage,
  type RawSnippet,
  type SyncRun,
  SyncRunStatus,
  type UtilityCalendarEvent,
  type WebhookEndpoint,
  type WorkflowCatalogItem,
  type WorkflowExecutionDetail,
  type WorkflowExecutionPage,
  WorkflowExecutionStatus,
  type WorkflowSchedulePage,
} from '../domain';
import type {
  GetRawSnippetParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListCalendarEventsParams,
  ListConnectionEntityRecordsParams,
  ListDeliveriesParams,
  ListEntityRecordsParams,
  ListExtractionsParams,
  ListNotificationDeliveriesParams,
  ListNotificationInboxParams,
  ListPoliciesParams,
  ListQuarantineParams,
  ListSchedulesParams,
  ListWorkflowsParams,
} from '../ports';
import { useOperatorSession, useOpsRepository } from './providers';
import { opsQueryKeys } from './query-keys';

const HEALTH_POLL_MS = 15_000;
const ACTIVE_EXTRACTION_POLL_MS = 5_000;
const ACTIVE_SYNC_RUN_POLL_MS = 2_000;
const SCHEDULED_RUNS_POLL_MS = 10_000;
const NOTIFICATION_UNREAD_POLL_MS = 30_000;

function hasActiveSyncRuns(runs: readonly SyncRun[]): boolean {
  return runs.some(
    (run) => run.status === SyncRunStatus.QUEUED || run.status === SyncRunStatus.RUNNING,
  );
}

function isTerminalAuthProblem<T>(data: Result<T, ApiProblem> | undefined): boolean {
  if (!data || data.ok) {
    return false;
  }
  return data.error.status === 401 || data.error.status === 403;
}

/**
 * Preserves previous page data ONLY within the same (orgUnitId, subject, optional batchId) scope,
 * preventing cross-OU or cross-batch data leaks during transitions.
 */
function keepPreviousWithinScope<T>(
  orgUnitId: string,
  subject: string,
  scopePredicate?: (previousQueryKey: readonly unknown[]) => boolean,
): PlaceholderDataFunction<Result<T, ApiProblem>, Error, Result<T, ApiProblem>, readonly unknown[]> {
  return (previousData, previousQuery) => {
    if (!previousQuery) {
      return undefined;
    }
    if (previousQuery.queryKey[1] !== orgUnitId || previousQuery.queryKey[2] !== subject) {
      return undefined;
    }
    if (scopePredicate && !scopePredicate(previousQuery.queryKey)) {
      return undefined;
    }
    return previousData;
  };
}

export function useHealthOverview(): PlatformResultQueryView<HealthOverview> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<HealthOverview, ApiProblem>>({
    queryKey: opsQueryKeys.healthOverview(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.getHealthOverview(signal) : skipToken,
    staleTime: resultQueryStaleTime(15_000),
    refetchInterval: (q) => (isTerminalAuthProblem(q.state.data) ? false : HEALTH_POLL_MS),
    refetchIntervalInBackground: false,
  });
  return projectPlatformResultQuery(query);
}

export function usePipelines(): PlatformResultQueryView<readonly PipelineSummary[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly PipelineSummary[], ApiProblem>>({
    queryKey: opsQueryKeys.pipelines(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.listPipelines(signal) : skipToken,
    staleTime: resultQueryStaleTime(30_000),
  });
  return projectPlatformResultQuery(query);
}

export function useBatches(
  params?: ListBatchesParams,
): PlatformResultQueryView<OpsPage<BatchManifest>> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<OpsPage<BatchManifest>, ApiProblem>>({
    queryKey: opsQueryKeys.batches(orgUnitId, subject, params),
    queryFn: canQuery ? ({ signal }) => repo.listBatches(params, signal) : skipToken,
    staleTime: resultQueryStaleTime(15_000),
    placeholderData: keepPreviousWithinScope<OpsPage<BatchManifest>>(orgUnitId, subject),
  });
  return projectPlatformResultQuery(query);
}

export function useBatchRawSnippet(
  params: GetRawSnippetParams | null,
): PlatformResultQueryView<RawSnippet> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const activeParams =
    isAuthenticated && !isLoading && params && params.batchId.trim().length > 0 ? params : null;
  const query = useQuery<Result<RawSnippet, ApiProblem>>({
    queryKey: opsQueryKeys.rawSnippet(orgUnitId, subject, activeParams ?? { batchId: '' }),
    queryFn: activeParams
      ? ({ signal }) => repo.getBatchRawSnippet(activeParams, signal)
      : skipToken,
    staleTime: resultQueryStaleTime(60_000),
  });
  return projectPlatformResultQuery(query);
}

export function useBatchQuarantine(
  params: ListQuarantineParams | null,
): PlatformResultQueryView<QuarantinePage> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const activeParams =
    isAuthenticated && !isLoading && params && params.batchId.trim().length > 0 ? params : null;
  const query = useQuery<Result<QuarantinePage, ApiProblem>>({
    queryKey: opsQueryKeys.quarantine(orgUnitId, subject, activeParams ?? { batchId: '' }),
    queryFn: activeParams
      ? ({ signal }) => repo.listBatchQuarantine(activeParams, signal)
      : skipToken,
    staleTime: resultQueryStaleTime(15_000),
    placeholderData: keepPreviousWithinScope<QuarantinePage>(
      orgUnitId,
      subject,
      activeParams?.batchId !== undefined
        ? (prevKey) => {
            const prevParams: unknown = prevKey[5];
            return (
              typeof prevParams === 'object' &&
              prevParams !== null &&
              'batchId' in prevParams &&
              prevParams.batchId === activeParams.batchId
            );
          }
        : undefined,
    ),
  });
  return projectPlatformResultQuery(query);
}

export function useExtractions(
  params?: ListExtractionsParams,
): PlatformResultQueryView<OpsPage<ExtractionJob>> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<OpsPage<ExtractionJob>, ApiProblem>>({
    queryKey: opsQueryKeys.extractions(orgUnitId, subject, params),
    queryFn: canQuery ? ({ signal }) => repo.listExtractions(params, signal) : skipToken,
    staleTime: resultQueryStaleTime(10_000),
    placeholderData: keepPreviousWithinScope<OpsPage<ExtractionJob>>(orgUnitId, subject),
  });
  return projectPlatformResultQuery(query);
}

export function useExtractionDetail(
  jobId: string,
): PlatformResultQueryView<ExtractionJobDetail> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const cleanJobId = jobId.trim();
  const canQuery = isAuthenticated && !isLoading && cleanJobId.length > 0;
  const query = useQuery<Result<ExtractionJobDetail, ApiProblem>>({
    queryKey: opsQueryKeys.extractionDetail(orgUnitId, subject, cleanJobId),
    queryFn: canQuery ? ({ signal }) => repo.getExtractionDetail(cleanJobId, signal) : skipToken,
    staleTime: resultQueryStaleTime(5_000),
    refetchInterval: (q) => {
      const current = q.state.data;
      if (isTerminalAuthProblem(current)) {
        return false;
      }
      if (current?.ok && current.value.job.status === ExtractionJobStatus.RUNNING) {
        return ACTIVE_EXTRACTION_POLL_MS;
      }
      return false;
    },
    refetchIntervalInBackground: false,
  });
  return projectPlatformResultQuery(query);
}

export function useDeliveries(
  params?: ListDeliveriesParams,
): PlatformResultQueryView<OpsPage<DeliveryLedgerItem>> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<OpsPage<DeliveryLedgerItem>, ApiProblem>>({
    queryKey: opsQueryKeys.deliveries(orgUnitId, subject, params),
    queryFn: canQuery ? ({ signal }) => repo.listDeliveries(params, signal) : skipToken,
    staleTime: resultQueryStaleTime(15_000),
    placeholderData: keepPreviousWithinScope<OpsPage<DeliveryLedgerItem>>(orgUnitId, subject),
  });
  return projectPlatformResultQuery(query);
}

export function useDeliveryDetail(
  deliveryId: string,
): PlatformResultQueryView<DeliveryLedgerDetail> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const cleanId = deliveryId.trim();
  const canQuery = isAuthenticated && !isLoading && cleanId.length > 0;
  const query = useQuery<Result<DeliveryLedgerDetail, ApiProblem>>({
    queryKey: opsQueryKeys.deliveryDetail(orgUnitId, subject, cleanId),
    queryFn: canQuery ? ({ signal }) => repo.getDeliveryDetail(cleanId, signal) : skipToken,
    staleTime: resultQueryStaleTime(10_000),
  });
  return projectPlatformResultQuery(query);
}

export function useLineageSearch(
  searchQuery: string,
): PlatformResultQueryView<LineageSearchResult> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const trimmed = searchQuery.trim();
  const canQuery = isAuthenticated && !isLoading && trimmed.length > 0;
  const query = useQuery<Result<LineageSearchResult, ApiProblem>>({
    queryKey: opsQueryKeys.lineageSearch(orgUnitId, subject, trimmed),
    queryFn: canQuery ? ({ signal }) => repo.searchLineage(trimmed, signal) : skipToken,
    staleTime: resultQueryStaleTime(10_000),
  });
  return projectPlatformResultQuery(query);
}

export function useAuditLog(
  params?: ListAuditLogParams,
  options?: { readonly enabled?: boolean },
): PlatformResultQueryView<OpsPage<AuditLogItem>> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading && (options?.enabled ?? true);
  const query = useQuery<Result<OpsPage<AuditLogItem>, ApiProblem>>({
    queryKey: opsQueryKeys.auditLog(orgUnitId, subject, params),
    queryFn: canQuery ? ({ signal }) => repo.listAuditLog(params, signal) : skipToken,
    staleTime: resultQueryStaleTime(15_000),
    placeholderData: keepPreviousWithinScope<OpsPage<AuditLogItem>>(orgUnitId, subject),
  });
  return projectPlatformResultQuery(query);
}

export function useDataEntities(): PlatformResultQueryView<readonly DataEntityCatalogItem[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly DataEntityCatalogItem[], ApiProblem>>({
    queryKey: opsQueryKeys.dataEntities(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.listDataEntities(signal) : skipToken,
    staleTime: resultQueryStaleTime(30_000),
  });
  return projectPlatformResultQuery(query);
}

export function useDataEntityRecords(
  params: ListEntityRecordsParams,
): PlatformResultQueryView<DataEntityRecordsPage> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const cleanKey = params.entityKey.trim();
  const canQuery = isAuthenticated && !isLoading && cleanKey.length > 0;
  const query = useQuery<Result<DataEntityRecordsPage, ApiProblem>>({
    queryKey: opsQueryKeys.dataEntityRecords(orgUnitId, subject, params),
    queryFn: canQuery
      ? ({ signal }) => repo.listDataEntityRecords({ ...params, entityKey: cleanKey }, signal)
      : skipToken,
    staleTime: resultQueryStaleTime(10_000),
    placeholderData: keepPreviousWithinScope<DataEntityRecordsPage>(
      orgUnitId,
      subject,
      (prevKey) => {
        const prevParams: unknown = prevKey[5];
        return (
          typeof prevParams === 'object' &&
          prevParams !== null &&
          'entityKey' in prevParams &&
          prevParams.entityKey === cleanKey
        );
      },
    ),
  });
  return projectPlatformResultQuery(query);
}

export function useDataEntityRecordDetail(
  entityKey: string,
  recordId: string,
): PlatformResultQueryView<DataEntityRecordDetail> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const cleanKey = entityKey.trim();
  const cleanId = recordId.trim();
  const canQuery = isAuthenticated && !isLoading && cleanKey.length > 0 && cleanId.length > 0;
  const query = useQuery<Result<DataEntityRecordDetail, ApiProblem>>({
    queryKey: opsQueryKeys.dataEntityRecordDetail(orgUnitId, subject, cleanKey, cleanId),
    queryFn: canQuery
      ? ({ signal }) => repo.getDataEntityRecordDetail(cleanKey, cleanId, signal)
      : skipToken,
    staleTime: resultQueryStaleTime(10_000),
  });
  return projectPlatformResultQuery(query);
}

export function useOrphanQualityReport(): PlatformResultQueryView<OrphanQualityReport> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<OrphanQualityReport, ApiProblem>>({
    queryKey: opsQueryKeys.orphanQuality(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.getOrphanQualityReport(signal) : skipToken,
    staleTime: resultQueryStaleTime(30_000),
  });
  return projectPlatformResultQuery(query);
}

export function useConnectorCatalog(): PlatformResultQueryView<readonly ConnectorCatalogItem[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly ConnectorCatalogItem[], ApiProblem>>({
    queryKey: opsQueryKeys.connectorCatalog(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.listConnectorCatalog(signal) : skipToken,
    staleTime: resultQueryStaleTime(60_000),
  });
  return projectPlatformResultQuery(query);
}

export function useConnections(): PlatformResultQueryView<readonly ActiveConnectionCard[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly ActiveConnectionCard[], ApiProblem>>({
    queryKey: opsQueryKeys.connectionsList(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.listConnections(signal) : skipToken,
    staleTime: resultQueryStaleTime(10_000),
  });
  return projectPlatformResultQuery(query);
}

export function useConnectionDetail(
  connectionId: string,
): PlatformResultQueryView<ConnectionDetail> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const trimmed = connectionId.trim();
  const canQuery = isAuthenticated && !isLoading && trimmed.length > 0;
  const query = useQuery<Result<ConnectionDetail, ApiProblem>>({
    queryKey: opsQueryKeys.connectionDetail(orgUnitId, subject, trimmed),
    queryFn: canQuery ? ({ signal }) => repo.getConnectionDetail(trimmed, signal) : skipToken,
    staleTime: resultQueryStaleTime(5_000),
    refetchInterval: (q) => {
      const current = q.state.data;
      if (isTerminalAuthProblem(current)) {
        return false;
      }
      if (current?.ok && hasActiveSyncRuns(current.value.recentRuns)) {
        return ACTIVE_SYNC_RUN_POLL_MS;
      }
      return false;
    },
    refetchIntervalInBackground: false,
  });
  return projectPlatformResultQuery(query);
}

export function useConnectionRuns(
  connectionId: string,
): PlatformResultQueryView<readonly SyncRun[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const trimmed = connectionId.trim();
  const canQuery = isAuthenticated && !isLoading && trimmed.length > 0;
  const query = useQuery<Result<readonly SyncRun[], ApiProblem>>({
    queryKey: opsQueryKeys.connectionRuns(orgUnitId, subject, trimmed),
    queryFn: canQuery ? ({ signal }) => repo.listConnectionRuns(trimmed, signal) : skipToken,
    staleTime: resultQueryStaleTime(5_000),
    refetchInterval: (q) => {
      const current = q.state.data;
      if (isTerminalAuthProblem(current)) {
        return false;
      }
      if (current?.ok && hasActiveSyncRuns(current.value)) {
        return ACTIVE_SYNC_RUN_POLL_MS;
      }
      return false;
    },
    refetchIntervalInBackground: false,
  });
  return projectPlatformResultQuery(query);
}

export function useEntityRuns(
  connectionId: string,
  entityId: string,
  options?: { readonly watchSchedule?: boolean },
): PlatformResultQueryView<readonly SyncRun[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const cleanConn = connectionId.trim();
  const cleanEnt = entityId.trim();
  const canQuery = isAuthenticated && !isLoading && cleanConn.length > 0 && cleanEnt.length > 0;
  const watchSchedule = options?.watchSchedule ?? false;
  const query = useQuery<Result<readonly SyncRun[], ApiProblem>>({
    queryKey: opsQueryKeys.entityRuns(orgUnitId, subject, cleanConn, cleanEnt),
    queryFn: canQuery
      ? ({ signal }) => repo.listEntityRuns(cleanConn, cleanEnt, signal)
      : skipToken,
    staleTime: resultQueryStaleTime(5_000),
    refetchInterval: (q) => {
      const current = q.state.data;
      if (isTerminalAuthProblem(current)) {
        return false;
      }
      if (current?.ok && hasActiveSyncRuns(current.value)) {
        return ACTIVE_SYNC_RUN_POLL_MS;
      }
      if (watchSchedule) {
        return SCHEDULED_RUNS_POLL_MS;
      }
      return false;
    },
    refetchIntervalInBackground: false,
  });
  return projectPlatformResultQuery(query);
}

export function useConnectionEntityRecords(
  params: ListConnectionEntityRecordsParams,
): PlatformResultQueryView<DataEntityRecordsPage> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const cleanConn = params.connectionId.trim();
  const cleanEnt = params.entityId.trim();
  const canQuery = isAuthenticated && !isLoading && cleanConn.length > 0 && cleanEnt.length > 0;
  const normalizedParams: ListConnectionEntityRecordsParams = {
    ...params,
    connectionId: cleanConn,
    entityId: cleanEnt,
  };
  const query = useQuery<Result<DataEntityRecordsPage, ApiProblem>>({
    queryKey: opsQueryKeys.connectionEntityRecords(orgUnitId, subject, normalizedParams),
    queryFn: canQuery
      ? ({ signal }) => repo.listConnectionEntityRecords(normalizedParams, signal)
      : skipToken,
    staleTime: resultQueryStaleTime(10_000),
    placeholderData: keepPreviousWithinScope<DataEntityRecordsPage>(
      orgUnitId,
      subject,
      (prevKey) => prevKey[5] === cleanConn && prevKey[6] === cleanEnt,
    ),
  });
  return projectPlatformResultQuery(query);
}

export function useConnectionEntityRecordDetail(
  connectionId: string,
  entityId: string,
  recordId: string,
): PlatformResultQueryView<DataEntityRecordDetail> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const cleanConn = connectionId.trim();
  const cleanEnt = entityId.trim();
  const cleanRec = recordId.trim();
  const canQuery =
    isAuthenticated &&
    !isLoading &&
    cleanConn.length > 0 &&
    cleanEnt.length > 0 &&
    cleanRec.length > 0;
  const query = useQuery<Result<DataEntityRecordDetail, ApiProblem>>({
    queryKey: opsQueryKeys.connectionEntityRecordDetail(
      orgUnitId,
      subject,
      cleanConn,
      cleanEnt,
      cleanRec,
    ),
    queryFn: canQuery
      ? ({ signal }) =>
          repo.getConnectionEntityRecordDetail(cleanConn, cleanEnt, cleanRec, signal)
      : skipToken,
    staleTime: resultQueryStaleTime(10_000),
  });
  return projectPlatformResultQuery(query);
}

export function useWorkflowCatalog(): PlatformResultQueryView<readonly WorkflowCatalogItem[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly WorkflowCatalogItem[], ApiProblem>>({
    queryKey: opsQueryKeys.workflowCatalog(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.listWorkflowCatalog(signal) : skipToken,
    staleTime: resultQueryStaleTime(30_000),
  });
  return projectPlatformResultQuery(query);
}

export function useWorkflows(
  params?: ListWorkflowsParams,
  options?: { readonly autoRefresh?: boolean },
): PlatformResultQueryView<WorkflowExecutionPage> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<WorkflowExecutionPage, ApiProblem>>({
    queryKey: opsQueryKeys.workflows(orgUnitId, subject, params),
    queryFn: canQuery ? ({ signal }) => repo.listWorkflows(params, signal) : skipToken,
    placeholderData: keepPreviousWithinScope<WorkflowExecutionPage>(orgUnitId, subject),
    staleTime: resultQueryStaleTime(5_000),
    refetchInterval: (q) =>
      options?.autoRefresh && !isTerminalAuthProblem(q.state.data) ? 10_000 : false,
    refetchIntervalInBackground: false,
  });
  return projectPlatformResultQuery(query);
}

export function useWorkflowDetail(
  workflowId: string,
  runId?: string,
): PlatformResultQueryView<WorkflowExecutionDetail> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const trimmed = workflowId.trim();
  const canQuery = isAuthenticated && !isLoading && trimmed.length > 0;
  const query = useQuery<Result<WorkflowExecutionDetail, ApiProblem>>({
    queryKey: opsQueryKeys.workflowDetail(orgUnitId, subject, trimmed, runId),
    queryFn: canQuery
      ? ({ signal }) => repo.getWorkflowDetail(trimmed, runId, signal)
      : skipToken,
    staleTime: resultQueryStaleTime(5_000),
    refetchInterval: (q) => {
      const data = q.state.data;
      if (isTerminalAuthProblem(data)) {
        return false;
      }
      return data?.ok && data.value.summary.status === WorkflowExecutionStatus.RUNNING
        ? 5_000
        : false;
    },
    refetchIntervalInBackground: false,
  });
  return projectPlatformResultQuery(query);
}

export function useWorkflowSchedules(
  params?: ListSchedulesParams,
): PlatformResultQueryView<WorkflowSchedulePage> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<WorkflowSchedulePage, ApiProblem>>({
    queryKey: opsQueryKeys.workflowSchedules(orgUnitId, subject, params),
    queryFn: canQuery ? ({ signal }) => repo.listWorkflowSchedules(params, signal) : skipToken,
    placeholderData: keepPreviousWithinScope<WorkflowSchedulePage>(orgUnitId, subject),
    staleTime: resultQueryStaleTime(10_000),
  });
  return projectPlatformResultQuery(query);
}

export function useNotificationInbox(
  params?: ListNotificationInboxParams,
  options?: { readonly enabled?: boolean },
): PlatformResultQueryView<NotificationInboxPage> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading && (options?.enabled ?? true);
  const query = useQuery<Result<NotificationInboxPage, ApiProblem>>({
    queryKey: opsQueryKeys.notificationInbox(orgUnitId, subject, params),
    queryFn: canQuery ? ({ signal }) => repo.listNotificationInbox(params, signal) : skipToken,
    placeholderData: keepPreviousWithinScope<NotificationInboxPage>(orgUnitId, subject),
    staleTime: resultQueryStaleTime(10_000),
  });
  return projectPlatformResultQuery(query);
}

export function useNotificationUnreadCount(): PlatformResultQueryView<number> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<number, ApiProblem>>({
    queryKey: opsQueryKeys.notificationUnreadCount(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.getNotificationUnreadCount(signal) : skipToken,
    staleTime: resultQueryStaleTime(15_000),
    refetchInterval: (q) =>
      isTerminalAuthProblem(q.state.data) ? false : NOTIFICATION_UNREAD_POLL_MS,
    refetchIntervalInBackground: false,
  });
  return projectPlatformResultQuery(query);
}

export function useNotificationDeliveries(
  params?: ListNotificationDeliveriesParams,
): PlatformResultQueryView<NotificationDeliveriesPage> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<NotificationDeliveriesPage, ApiProblem>>({
    queryKey: opsQueryKeys.notificationDeliveries(orgUnitId, subject, params),
    queryFn: canQuery ? ({ signal }) => repo.listNotificationDeliveries(params, signal) : skipToken,
    placeholderData: keepPreviousWithinScope<NotificationDeliveriesPage>(orgUnitId, subject),
    staleTime: resultQueryStaleTime(10_000),
  });
  return projectPlatformResultQuery(query);
}

export function useNotificationRoutes(): PlatformResultQueryView<
  readonly NotificationRouteItem[]
> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly NotificationRouteItem[], ApiProblem>>({
    queryKey: opsQueryKeys.notificationRoutes(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.listNotificationRoutes(signal) : skipToken,
    staleTime: resultQueryStaleTime(15_000),
  });
  return projectPlatformResultQuery(query);
}

export function useNotificationPreferences(): PlatformResultQueryView<
  readonly NotificationPreferenceItem[]
> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly NotificationPreferenceItem[], ApiProblem>>({
    queryKey: opsQueryKeys.notificationPreferences(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.listNotificationPreferences(signal) : skipToken,
    staleTime: resultQueryStaleTime(15_000),
  });
  return projectPlatformResultQuery(query);
}

export function usePolicyTypes(): PlatformResultQueryView<readonly PolicyTypeDescriptor[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly PolicyTypeDescriptor[], ApiProblem>>({
    queryKey: opsQueryKeys.policyTypes(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => repo.listPolicyTypes(signal) : skipToken,
    staleTime: resultQueryStaleTime(60_000),
  });
  return projectPlatformResultQuery(query);
}

export function usePolicies(
  params?: ListPoliciesParams,
): PlatformResultQueryView<readonly PolicyRecord[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly PolicyRecord[], ApiProblem>>({
    queryKey: opsQueryKeys.policiesList(orgUnitId, subject, params),
    queryFn: canQuery ? ({ signal }) => repo.listPolicies(params, signal) : skipToken,
    staleTime: resultQueryStaleTime(15_000),
  });
  return projectPlatformResultQuery(query);
}

export function useCalendarEvents(
  params?: ListCalendarEventsParams,
): PlatformResultQueryView<readonly UtilityCalendarEvent[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly UtilityCalendarEvent[], ApiProblem>>({
    queryKey: opsQueryKeys.calendarEvents(orgUnitId, subject, params),
    queryFn: canQuery ? ({ signal }) => repo.listCalendarEvents(params, signal) : skipToken,
    staleTime: resultQueryStaleTime(15_000),
  });
  return projectPlatformResultQuery(query);
}

export function useWebhookEndpoints(
  boundConnectionId?: string,
): PlatformResultQueryView<readonly WebhookEndpoint[]> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading;
  const query = useQuery<Result<readonly WebhookEndpoint[], ApiProblem>>({
    queryKey: opsQueryKeys.webhookEndpoints(orgUnitId, subject, boundConnectionId),
    queryFn: canQuery
      ? ({ signal }) => repo.listWebhookEndpoints(boundConnectionId, signal)
      : skipToken,
    staleTime: resultQueryStaleTime(15_000),
  });
  return projectPlatformResultQuery(query);
}
