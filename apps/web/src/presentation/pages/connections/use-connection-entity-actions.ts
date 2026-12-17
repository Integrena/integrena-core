import type { ApiProblem } from '@integrena/ui';
import { useCallback, useEffect, useState } from 'react';
import {
  useSaveConnectionEntities,
  useStopEntitySync,
  useTriggerEntitySync,
} from '../../../application';
import {
  type ConnectionEntityConfig,
  SyncFromWindow,
  SyncMode,
  type SyncStrategyValue,
} from '../../../domain';

export function useConnectionEntityActions(
  connectionId: string,
  entities: readonly ConnectionEntityConfig[],
) {
  const saveEntitiesMutation = useSaveConnectionEntities();
  const syncMutation = useTriggerEntitySync();
  const stopMutation = useStopEntitySync();

  const [selectedEntityIds, setSelectedEntityIds] = useState<ReadonlySet<string>>(new Set());
  const [isSyncingSelected, setIsSyncingSelected] = useState(false);
  const [bulkSyncProblem, setBulkSyncProblem] = useState<ApiProblem | null>(null);
  const [syncingEntityId, setSyncingEntityId] = useState<string | null>(null);

  useEffect(() => {
    const validIds = new Set(entities.map((e) => e.id));
    setSelectedEntityIds((prev) => {
      if (prev.size === 0) return prev;
      let changed = false;
      const next = new Set<string>();
      for (const id of prev) {
        if (validIds.has(id)) next.add(id);
        else changed = true;
      }
      return changed ? next : prev;
    });
  }, [entities]);

  const { reset: resetSave, mutate: mutateSave } = saveEntitiesMutation;
  const { reset: resetSync, mutateAsync: mutateSyncAsync } = syncMutation;
  const { reset: resetStop, mutate: mutateStop } = stopMutation;

  const clearErrors = useCallback((): void => {
    setBulkSyncProblem(null);
    resetSave();
    resetSync();
    resetStop();
  }, [resetSave, resetStop, resetSync]);

  const handleToggleSelectGroup = useCallback(
    (group: readonly ConnectionEntityConfig[], allSelected: boolean): void => {
      setSelectedEntityIds((prev) => {
        const next = new Set(prev);
        for (const entity of group) {
          if (allSelected) next.delete(entity.id);
          else next.add(entity.id);
        }
        return next;
      });
    },
    [],
  );

  const handleToggleEntitySelection = useCallback((entityId: string): void => {
    setSelectedEntityIds((prev) => {
      const next = new Set(prev);
      if (next.has(entityId)) next.delete(entityId);
      else next.add(entityId);
      return next;
    });
  }, []);

  const handleToggleEntityEnabled = useCallback(
    (entity: ConnectionEntityConfig): void => {
      clearErrors();
      mutateSave({
        connectionId,
        entities: [
          {
            sourceEntityName: entity.sourceEntityName,
            canonicalEntityType: entity.canonicalEntityType,
            isEnabled: !entity.isEnabled,
            syncMode: entity.syncMode,
            syncStrategy: entity.syncStrategy,
            syncFrom: entity.syncFrom,
            syncFromAtUtc: entity.syncFrom === SyncFromWindow.CUSTOM ? entity.syncFromAtUtc : null,
            scheduleInterval:
              entity.syncMode === SyncMode.SCHEDULED ? (entity.scheduleInterval ?? '15m') : null,
            entitySchema: entity.entitySchema,
          },
        ],
      });
    },
    [clearErrors, connectionId, mutateSave],
  );

  const handleSyncEntityNow = useCallback(
    async (
      entity: ConnectionEntityConfig,
      strategyOverride?: SyncStrategyValue,
    ): Promise<boolean> => {
      clearErrors();
      setSyncingEntityId(entity.id);
      try {
        const res = await mutateSyncAsync({
          connectionId,
          entityId: entity.id,
          syncStrategy: strategyOverride,
        });
        return res.ok;
      } finally {
        setSyncingEntityId(null);
      }
    },
    [clearErrors, connectionId, mutateSyncAsync],
  );

  const handleStopEntity = useCallback(
    async (entity: ConnectionEntityConfig): Promise<void> => {
      clearErrors();
      mutateStop({ connectionId, entityId: entity.id, clearSchedule: true });
    },
    [clearErrors, connectionId, mutateStop],
  );

  const handleSyncSelected = async (): Promise<void> => {
    const targets = entities.filter((e) => e.isEnabled && selectedEntityIds.has(e.id));
    if (targets.length === 0 || isSyncingSelected) return;
    clearErrors();
    setIsSyncingSelected(true);
    try {
      for (const entity of targets) {
        const res = await mutateSyncAsync({ connectionId, entityId: entity.id });
        if (!res.ok) {
          setBulkSyncProblem(res.error);
          break;
        }
      }
    } catch (error) {
      setBulkSyncProblem({
        code: 'NETWORK_FAILURE',
        status: 0,
        message: error instanceof Error ? error.message : 'Unable to trigger bulk sync.',
      });
    } finally {
      setIsSyncingSelected(false);
    }
  };

  const problem =
    bulkSyncProblem ??
    (saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
      ? saveEntitiesMutation.data.error
      : null) ??
    (syncMutation.data && !syncMutation.data.ok ? syncMutation.data.error : null) ??
    (stopMutation.data && !stopMutation.data.ok ? stopMutation.data.error : null);

  const syncProblem = syncMutation.data && !syncMutation.data.ok ? syncMutation.data.error : null;

  return {
    selectedEntityIds,
    isSyncingSelected,
    syncingEntityId,
    isStopPending: stopMutation.isPending,
    problem,
    syncProblem,
    clearErrors,
    resetSync,
    handleToggleSelectGroup,
    handleToggleEntitySelection,
    handleToggleEntityEnabled,
    handleSyncEntityNow,
    handleStopEntity,
    handleSyncSelected,
  };
}
