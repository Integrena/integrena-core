import { type PlatformResultQueryView } from '@integrena/ui/network';
import {
  type AuditLogItem,
  type BatchManifest,
  type DeliveryLedgerDetail,
  type DeliveryLedgerItem,
  type ExtractionJob,
  type ExtractionJobDetail,
  ExtractionJobStatus,
  type HealthOverview,
  type LineageSearchResult,
  type OpsPage,
  type PipelineSummary,
  type QuarantinePage,
  type RawSnippet,
} from '../../domain';
import type {
  GetRawSnippetParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListDeliveriesParams,
  ListExtractionsParams,
  ListQuarantineParams,
} from '../../ports';
import { opsQueryKeys } from '../query-keys';
import { ACTIVE_EXTRACTION_POLL_MS, HEALTH_POLL_MS, useScopedResultQuery } from './_helpers';

export function useHealthOverview(): PlatformResultQueryView<HealthOverview> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.healthOverview,
    queryFn: (repo, signal) => repo.getHealthOverview(signal),
    staleMs: 15_000,
    refetchInterval: HEALTH_POLL_MS,
  });
}

export function usePipelines(): PlatformResultQueryView<readonly PipelineSummary[]> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.pipelines,
    queryFn: (repo, signal) => repo.listPipelines(signal),
    staleMs: 30_000,
  });
}

export function useBatches(
  params?: ListBatchesParams,
): PlatformResultQueryView<OpsPage<BatchManifest>> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) => opsQueryKeys.batches(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listBatches(params, signal),
    staleMs: 15_000,
    keepPrevious: true,
  });
}

export function useBatchRawSnippet(
  params: GetRawSnippetParams | null,
): PlatformResultQueryView<RawSnippet> {
  const cleanBatchId = params?.batchId.trim() ?? '';
  const activeParams = params && cleanBatchId.length > 0 ? params : null;
  return useScopedResultQuery({
    enabled: activeParams !== null,
    queryKey: (orgUnitId, subject) =>
      opsQueryKeys.rawSnippet(orgUnitId, subject, activeParams ?? { batchId: '' }),
    queryFn: (repo, signal) => repo.getBatchRawSnippet(activeParams ?? { batchId: '' }, signal),
    staleMs: 60_000,
  });
}

export function useBatchQuarantine(
  params: ListQuarantineParams | null,
): PlatformResultQueryView<QuarantinePage> {
  const cleanBatchId = params?.batchId.trim() ?? '';
  const activeParams = params && cleanBatchId.length > 0 ? params : null;
  return useScopedResultQuery({
    enabled: activeParams !== null,
    queryKey: (orgUnitId, subject) =>
      opsQueryKeys.quarantine(orgUnitId, subject, activeParams ?? { batchId: '' }),
    queryFn: (repo, signal) => repo.listBatchQuarantine(activeParams ?? { batchId: '' }, signal),
    staleMs: 15_000,
    keepPrevious: true,
    matchPreviousKey:
      activeParams !== null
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
  });
}

export function useExtractions(
  params?: ListExtractionsParams,
): PlatformResultQueryView<OpsPage<ExtractionJob>> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) => opsQueryKeys.extractions(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listExtractions(params, signal),
    staleMs: 10_000,
    keepPrevious: true,
  });
}

export function useExtractionDetail(
  jobId: string,
): PlatformResultQueryView<ExtractionJobDetail> {
  const cleanJobId = jobId.trim();
  return useScopedResultQuery({
    enabled: cleanJobId.length > 0,
    queryKey: (orgUnitId, subject) => opsQueryKeys.extractionDetail(orgUnitId, subject, cleanJobId),
    queryFn: (repo, signal) => repo.getExtractionDetail(cleanJobId, signal),
    staleMs: 5_000,
    refetchInterval: (current) =>
      current?.ok && current.value.job.status === ExtractionJobStatus.RUNNING
        ? ACTIVE_EXTRACTION_POLL_MS
        : false,
  });
}

export function useDeliveries(
  params?: ListDeliveriesParams,
): PlatformResultQueryView<OpsPage<DeliveryLedgerItem>> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) => opsQueryKeys.deliveries(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listDeliveries(params, signal),
    staleMs: 15_000,
    keepPrevious: true,
  });
}

export function useDeliveryDetail(
  deliveryId: string,
): PlatformResultQueryView<DeliveryLedgerDetail> {
  const cleanId = deliveryId.trim();
  return useScopedResultQuery({
    enabled: cleanId.length > 0,
    queryKey: (orgUnitId, subject) => opsQueryKeys.deliveryDetail(orgUnitId, subject, cleanId),
    queryFn: (repo, signal) => repo.getDeliveryDetail(cleanId, signal),
    staleMs: 10_000,
  });
}

export function useLineageSearch(
  searchQuery: string,
): PlatformResultQueryView<LineageSearchResult> {
  const trimmed = searchQuery.trim();
  return useScopedResultQuery({
    enabled: trimmed.length > 0,
    queryKey: (orgUnitId, subject) => opsQueryKeys.lineageSearch(orgUnitId, subject, trimmed),
    queryFn: (repo, signal) => repo.searchLineage(trimmed, signal),
    staleMs: 10_000,
  });
}

export function useAuditLog(
  params?: ListAuditLogParams,
  options?: { readonly enabled?: boolean },
): PlatformResultQueryView<OpsPage<AuditLogItem>> {
  return useScopedResultQuery({
    enabled: options?.enabled ?? true,
    queryKey: (orgUnitId, subject) => opsQueryKeys.auditLog(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listAuditLog(params, signal),
    staleMs: 15_000,
    keepPrevious: true,
  });
}
