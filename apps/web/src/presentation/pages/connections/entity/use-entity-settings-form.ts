import { useEffect, useMemo, useRef, useState } from 'react';
import { useOpsToast, useSaveConnectionEntities } from '../../../../application';
import {
  type ConnectionEntityConfig,
  SyncFromWindow,
  type SyncFromWindowValue,
  SyncMode,
  type SyncModeValue,
  SyncStrategy,
  type SyncStrategyValue,
} from '../../../../domain';
import {
  parseScheduleToDraft,
  type ScheduleDraft,
  serializeScheduleDraft,
} from '../../../shared';
import { parseCustomUtcInput } from '../entity-sync-helpers';

export function useEntitySettingsForm(
  connectionId: string,
  entity: ConnectionEntityConfig,
  onDetailMutated: () => void,
) {
  const opsToast = useOpsToast();
  const saveEntitiesMutation = useSaveConnectionEntities();

  const [draftEnabled, setDraftEnabled] = useState(entity.isEnabled);
  const [draftStrategy, setDraftStrategy] = useState<SyncStrategyValue>(entity.syncStrategy);
  const [draftSyncFrom, setDraftSyncFrom] = useState<SyncFromWindowValue>(entity.syncFrom);
  const [draftSyncFromAtUtc, setDraftSyncFromAtUtc] = useState(
    entity.syncFromAtUtc ? entity.syncFromAtUtc.slice(0, 16) : '',
  );
  const [draftSyncMode, setDraftSyncMode] = useState<SyncModeValue>(entity.syncMode);
  const [draftSchedule, setDraftSchedule] = useState<ScheduleDraft>(() =>
    parseScheduleToDraft(entity.scheduleInterval),
  );
  const [draftScheduleError, setDraftScheduleError] = useState<string | null>(null);
  const [isSettingsDraftDirty, setIsSettingsDraftDirty] = useState(false);

  const entitySettingsVersion = `${entity.id}|${entity.isEnabled}|${entity.syncStrategy}|${entity.syncFrom}|${entity.syncFromAtUtc ?? ''}|${entity.syncMode}|${entity.scheduleInterval ?? ''}`;
  const hydratedEntityIdRef = useRef<string | null>(entity.id);
  const hydratedEntityVersionRef = useRef<string | null>(entitySettingsVersion);

  useEffect(() => {
    const isDifferentEntity = hydratedEntityIdRef.current !== entity.id;
    if (
      !isDifferentEntity &&
      (isSettingsDraftDirty || hydratedEntityVersionRef.current === entitySettingsVersion)
    ) {
      return;
    }
    hydratedEntityIdRef.current = entity.id;
    hydratedEntityVersionRef.current = entitySettingsVersion;
    setDraftEnabled(entity.isEnabled);
    setDraftStrategy(entity.syncStrategy);
    setDraftSyncFrom(entity.syncFrom);
    setDraftSyncFromAtUtc(entity.syncFromAtUtc ? entity.syncFromAtUtc.slice(0, 16) : '');
    setDraftSyncMode(entity.syncMode);
    setDraftSchedule(parseScheduleToDraft(entity.scheduleInterval));
    setDraftScheduleError(null);
    if (isDifferentEntity) setIsSettingsDraftDirty(false);
  }, [entity, entitySettingsVersion, isSettingsDraftDirty]);

  const serializedSchedule = useMemo(() => serializeScheduleDraft(draftSchedule), [draftSchedule]);

  const settingsDirty = Boolean(
    draftEnabled !== entity.isEnabled ||
      draftStrategy !== entity.syncStrategy ||
      draftSyncFrom !== entity.syncFrom ||
      (draftSyncFrom === SyncFromWindow.CUSTOM &&
        draftSyncFromAtUtc !== (entity.syncFromAtUtc ? entity.syncFromAtUtc.slice(0, 16) : '')) ||
      draftSyncMode !== entity.syncMode ||
      (draftSyncMode === SyncMode.SCHEDULED &&
        (!serializedSchedule.ok ||
          serializedSchedule.value !== (entity.scheduleInterval ?? '15m'))),
  );

  const handleSaveSettings = async (event: React.FormEvent<HTMLFormElement>): Promise<void> => {
    event.preventDefault();
    let resolvedScheduleInterval: string | null = null;
    if (draftSyncMode === SyncMode.SCHEDULED) {
      const parsed = serializeScheduleDraft(draftSchedule);
      if (!parsed.ok) {
        setDraftScheduleError(parsed.error);
        opsToast.error(parsed.error);
        return;
      }
      resolvedScheduleInterval = parsed.value;
    }
    setDraftScheduleError(null);
    const parsedUtc = parseCustomUtcInput(draftSyncFrom, draftSyncFromAtUtc);
    if (!parsedUtc.ok) {
      opsToast.error('Select a valid UTC start date/time for Custom sync window.');
      return;
    }
    saveEntitiesMutation.reset();
    const res = await saveEntitiesMutation.mutateAsync({
      connectionId,
      entities: [
        {
          sourceEntityName: entity.sourceEntityName,
          canonicalEntityType: entity.canonicalEntityType,
          isEnabled: draftEnabled,
          syncMode: draftSyncMode,
          syncStrategy: draftStrategy,
          syncFrom: draftSyncFrom,
          syncFromAtUtc: parsedUtc.iso,
          scheduleInterval: resolvedScheduleInterval,
          entitySchema: entity.entitySchema,
        },
      ],
    });
    if (res.ok) {
      hydratedEntityVersionRef.current = entitySettingsVersion;
      setIsSettingsDraftDirty(false);
      onDetailMutated();
    }
  };

  return {
    saveEntitiesMutation,
    draftEnabled,
    setDraftEnabled: (v: boolean) => {
      setDraftEnabled(v);
      setIsSettingsDraftDirty(true);
    },
    draftStrategy,
    setDraftStrategy: (v: SyncStrategyValue) => {
      setDraftStrategy(v);
      setIsSettingsDraftDirty(true);
    },
    draftSyncFrom,
    setDraftSyncFrom: (v: SyncFromWindowValue) => {
      setDraftSyncFrom(v);
      setIsSettingsDraftDirty(true);
    },
    draftSyncFromAtUtc,
    setDraftSyncFromAtUtc: (v: string) => {
      setDraftSyncFromAtUtc(v);
      setIsSettingsDraftDirty(true);
    },
    draftSyncMode,
    setDraftSyncMode: (v: SyncModeValue) => {
      setDraftSyncMode(v);
      if (v !== SyncMode.WEBHOOK) setDraftStrategy(SyncStrategy.INCREMENTAL);
      setIsSettingsDraftDirty(true);
    },
    draftSchedule,
    setDraftSchedule: (v: ScheduleDraft) => {
      setDraftSchedule(v);
      setDraftScheduleError(null);
      setIsSettingsDraftDirty(true);
    },
    draftScheduleError,
    settingsDirty,
    handleSaveSettings,
  };
}
