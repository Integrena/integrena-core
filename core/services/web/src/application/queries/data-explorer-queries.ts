import { type PlatformResultQueryView } from '@integrena/ui/network';
import {
  type DataEntityCatalogItem,
  type DataEntityRecordDetail,
  type DataEntityRecordsPage,
  type OrphanQualityReport,
} from '../../domain';
import type { ListEntityRecordsParams } from '../../ports';
import { opsQueryKeys } from '../query-keys';
import { useScopedResultQuery } from './_helpers';

export function useDataEntities(): PlatformResultQueryView<readonly DataEntityCatalogItem[]> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.dataEntities,
    queryFn: (repo, signal) => repo.listDataEntities(signal),
    staleMs: 30_000,
  });
}

export function useDataEntityRecords(
  params: ListEntityRecordsParams,
): PlatformResultQueryView<DataEntityRecordsPage> {
  const cleanKey = params.entityKey.trim();
  return useScopedResultQuery({
    enabled: cleanKey.length > 0,
    queryKey: (orgUnitId, subject) => opsQueryKeys.dataEntityRecords(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listDataEntityRecords({ ...params, entityKey: cleanKey }, signal),
    staleMs: 10_000,
    keepPrevious: true,
    matchPreviousKey: (prevKey) => {
      const prevParams: unknown = prevKey[5];
      return (
        typeof prevParams === 'object' &&
        prevParams !== null &&
        'entityKey' in prevParams &&
        prevParams.entityKey === cleanKey
      );
    },
  });
}

export function useDataEntityRecordDetail(
  entityKey: string,
  recordId: string,
): PlatformResultQueryView<DataEntityRecordDetail> {
  const cleanKey = entityKey.trim();
  const cleanId = recordId.trim();
  return useScopedResultQuery({
    enabled: cleanKey.length > 0 && cleanId.length > 0,
    queryKey: (orgUnitId, subject) =>
      opsQueryKeys.dataEntityRecordDetail(orgUnitId, subject, cleanKey, cleanId),
    queryFn: (repo, signal) => repo.getDataEntityRecordDetail(cleanKey, cleanId, signal),
    staleMs: 10_000,
  });
}

export function useOrphanQualityReport(): PlatformResultQueryView<OrphanQualityReport> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.orphanQuality,
    queryFn: (repo, signal) => repo.getOrphanQualityReport(signal),
    staleMs: 30_000,
  });
}
