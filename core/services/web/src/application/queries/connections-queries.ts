import { type PlatformResultQueryView } from '@integrena/ui/network';
import {
  type ActiveConnectionCard,
  type ConnectionDetail,
  type ConnectorCatalogItem,
  type DataEntityRecordDetail,
  type DataEntityRecordsPage,
  type SyncRun,
} from '../../domain';
import type { ListConnectionEntityRecordsParams } from '../../ports';
import { opsQueryKeys } from '../query-keys';
import {
  ACTIVE_SYNC_RUN_POLL_MS,
  hasActiveSyncRuns,
  SCHEDULED_RUNS_POLL_MS,
  useScopedResultQuery,
} from './_helpers';

export function useConnectorCatalog(): PlatformResultQueryView<readonly ConnectorCatalogItem[]> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.connectorCatalog,
    queryFn: (repo, signal) => repo.listConnectorCatalog(signal),
    staleMs: 60_000,
  });
}

export function useConnections(): PlatformResultQueryView<readonly ActiveConnectionCard[]> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.connectionsList,
    queryFn: (repo, signal) => repo.listConnections(signal),
    staleMs: 10_000,
  });
}

export function useConnectionDetail(
  connectionId: string,
): PlatformResultQueryView<ConnectionDetail> {
  const trimmed = connectionId.trim();
  return useScopedResultQuery({
    enabled: trimmed.length > 0,
    queryKey: (orgUnitId, subject) => opsQueryKeys.connectionDetail(orgUnitId, subject, trimmed),
    queryFn: (repo, signal) => repo.getConnectionDetail(trimmed, signal),
    staleMs: 5_000,
    refetchInterval: (current) =>
      current?.ok && hasActiveSyncRuns(current.value.recentRuns) ? ACTIVE_SYNC_RUN_POLL_MS : false,
  });
}

export function useConnectionRuns(
  connectionId: string,
): PlatformResultQueryView<readonly SyncRun[]> {
  const trimmed = connectionId.trim();
  return useScopedResultQuery({
    enabled: trimmed.length > 0,
    queryKey: (orgUnitId, subject) => opsQueryKeys.connectionRuns(orgUnitId, subject, trimmed),
    queryFn: (repo, signal) => repo.listConnectionRuns(trimmed, signal),
    staleMs: 5_000,
    refetchInterval: (current) =>
      current?.ok && hasActiveSyncRuns(current.value) ? ACTIVE_SYNC_RUN_POLL_MS : false,
  });
}

export function useEntityRuns(
  connectionId: string,
  entityId: string,
  options?: { readonly watchSchedule?: boolean },
): PlatformResultQueryView<readonly SyncRun[]> {
  const cleanConn = connectionId.trim();
  const cleanEnt = entityId.trim();
  const watchSchedule = options?.watchSchedule ?? false;
  return useScopedResultQuery({
    enabled: cleanConn.length > 0 && cleanEnt.length > 0,
    queryKey: (orgUnitId, subject) =>
      opsQueryKeys.entityRuns(orgUnitId, subject, cleanConn, cleanEnt),
    queryFn: (repo, signal) => repo.listEntityRuns(cleanConn, cleanEnt, signal),
    staleMs: 5_000,
    refetchInterval: (current) => {
      if (current?.ok && hasActiveSyncRuns(current.value)) {
        return ACTIVE_SYNC_RUN_POLL_MS;
      }
      return watchSchedule ? SCHEDULED_RUNS_POLL_MS : false;
    },
  });
}

export function useConnectionEntityRecords(
  params: ListConnectionEntityRecordsParams,
): PlatformResultQueryView<DataEntityRecordsPage> {
  const cleanConn = params.connectionId.trim();
  const cleanEnt = params.entityId.trim();
  const normalizedParams: ListConnectionEntityRecordsParams = {
    ...params,
    connectionId: cleanConn,
    entityId: cleanEnt,
  };
  return useScopedResultQuery({
    enabled: cleanConn.length > 0 && cleanEnt.length > 0,
    queryKey: (orgUnitId, subject) =>
      opsQueryKeys.connectionEntityRecords(orgUnitId, subject, normalizedParams),
    queryFn: (repo, signal) => repo.listConnectionEntityRecords(normalizedParams, signal),
    staleMs: 10_000,
    keepPrevious: true,
    matchPreviousKey: (prevKey) => prevKey[5] === cleanConn && prevKey[6] === cleanEnt,
  });
}

export function useConnectionEntityRecordDetail(
  connectionId: string,
  entityId: string,
  recordId: string,
): PlatformResultQueryView<DataEntityRecordDetail> {
  const cleanConn = connectionId.trim();
  const cleanEnt = entityId.trim();
  const cleanRec = recordId.trim();
  return useScopedResultQuery({
    enabled: cleanConn.length > 0 && cleanEnt.length > 0 && cleanRec.length > 0,
    queryKey: (orgUnitId, subject) =>
      opsQueryKeys.connectionEntityRecordDetail(orgUnitId, subject, cleanConn, cleanEnt, cleanRec),
    queryFn: (repo, signal) =>
      repo.getConnectionEntityRecordDetail(cleanConn, cleanEnt, cleanRec, signal),
    staleMs: 10_000,
  });
}
