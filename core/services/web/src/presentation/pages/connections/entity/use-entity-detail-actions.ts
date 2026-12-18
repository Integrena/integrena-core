import { useQueryClient } from '@tanstack/react-query';
import { useCallback, useEffect, useRef } from 'react';
import {
  opsQueryKeys,
  useOperatorSession,
  useSaveConnectionEntities,
  useStopEntitySync,
  useTriggerEntitySync,
} from '../../../../application';
import {
  type ConnectionEntityConfig,
  SyncMode,
  type SyncRun,
  SyncRunStatus,
  type SyncStrategyValue,
} from '../../../../domain';

export function useEntityDetailActions(args: {
  readonly connectionId: string;
  readonly entityId: string;
  readonly entity: ConnectionEntityConfig | null;
  readonly runs: readonly SyncRun[];
  readonly detailRefetch: () => Promise<unknown>;
  readonly runsRefetch: () => Promise<unknown>;
}) {
  const { connectionId, entityId, entity, runs, detailRefetch, runsRefetch } = args;
  const queryClient = useQueryClient();
  const session = useOperatorSession();
  const saveEntitiesMutation = useSaveConnectionEntities();
  const syncMutation = useTriggerEntitySync();
  const stopMutation = useStopEntitySync();

  const invalidateEntityRecords = useCallback((): void => {
    void queryClient.invalidateQueries({
      queryKey: opsQueryKeys.connectionEntityRecordsPrefix(
        session.orgUnitId,
        session.subject,
        connectionId,
        entityId,
      ),
    });
  }, [connectionId, entityId, queryClient, session.orgUnitId, session.subject]);

  const { mutateAsync: syncMutateAsync } = syncMutation;
  const { mutateAsync: stopMutateAsync } = stopMutation;

  const latestRun = runs[0] ?? null;
  const hasActiveRun =
    latestRun?.status === SyncRunStatus.RUNNING || latestRun?.status === SyncRunStatus.QUEUED;
  const wasActiveRunRef = useRef(false);
  useEffect(() => {
    wasActiveRunRef.current = false;
  }, [connectionId, entityId]);
  useEffect(() => {
    if (wasActiveRunRef.current && !hasActiveRun) {
      void detailRefetch();
      invalidateEntityRecords();
    }
    wasActiveRunRef.current = hasActiveRun;
  }, [detailRefetch, hasActiveRun, invalidateEntityRecords]);

  const canStop = Boolean(entity) && (hasActiveRun || entity?.syncMode === SyncMode.SCHEDULED);

  const handleSyncNow = useCallback(
    async (strategyOverride?: SyncStrategyValue): Promise<void> => {
      if (!entity) return;
      const res = await syncMutateAsync({
        connectionId,
        entityId: entity.id,
        syncStrategy: strategyOverride,
      });
      if (res.ok) {
        void runsRefetch();
        invalidateEntityRecords();
      }
    },
    [connectionId, entity, invalidateEntityRecords, runsRefetch, syncMutateAsync],
  );

  const handleStopSync = useCallback(async (): Promise<void> => {
    if (!entity) return;
    const res = await stopMutateAsync({ connectionId, entityId: entity.id, clearSchedule: true });
    if (res.ok) {
      void runsRefetch();
      void detailRefetch();
    }
  }, [connectionId, detailRefetch, entity, runsRefetch, stopMutateAsync]);

  const handleTogglePaused = (): void => {
    if (!entity) return;
    saveEntitiesMutation.mutate({
      connectionId,
      entities: [
        {
          sourceEntityName: entity.sourceEntityName,
          canonicalEntityType: entity.canonicalEntityType,
          isEnabled: !entity.isEnabled,
          syncMode: entity.syncMode,
          syncStrategy: entity.syncStrategy,
          syncFrom: entity.syncFrom,
          syncFromAtUtc: entity.syncFromAtUtc,
          scheduleInterval: entity.scheduleInterval,
          entitySchema: entity.entitySchema,
        },
      ],
    });
  };

  const mutationProblem =
    (saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
      ? saveEntitiesMutation.data.error
      : null) ??
    (syncMutation.data && !syncMutation.data.ok ? syncMutation.data.error : null) ??
    (stopMutation.data && !stopMutation.data.ok ? stopMutation.data.error : null);

  return {
    latestRun,
    hasActiveRun,
    canStop,
    isPausePending: saveEntitiesMutation.isPending,
    isStopPending: stopMutation.isPending,
    isSyncPending: syncMutation.isPending,
    mutationProblem,
    resetMutations: () => {
      saveEntitiesMutation.reset();
      syncMutation.reset();
      stopMutation.reset();
    },
    invalidateEntityRecords,
    handleSyncNow,
    handleStopSync,
    handleTogglePaused,
  };
}
