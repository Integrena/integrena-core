import { formatLocalTimestamp } from '@integrena/ui';
import {
  type ConnectionEntityConfig,
  type DiscoveredEntity,
  type SaveConnectionEntityInput,
  SyncFromWindow,
  type SyncFromWindowValue,
  SyncMode,
  type SyncRun,
  SyncRunStatus,
  SyncStrategy,
} from '../../../domain';
import { formatScheduleBadge } from '../../shared';

export const INITIAL_SYNC_WINDOW_OPTIONS: readonly {
  readonly value: SyncFromWindowValue;
  readonly label: string;
  readonly description: string;
}[] = [
  {
    value: SyncFromWindow.ALL,
    label: 'All Time',
    description: 'Backfill every historical record available from the source.',
  },
  {
    value: SyncFromWindow.LAST_30D,
    label: 'Last 30 Days',
    description: 'Backfill records updated within the last 30 days.',
  },
  {
    value: SyncFromWindow.LAST_7D,
    label: 'Last 7 Days',
    description: 'Backfill records updated within the last 7 days.',
  },
  {
    value: SyncFromWindow.LAST_24H,
    label: 'Last 24 Hours',
    description: 'Backfill only the last 24 hours of records.',
  },
  {
    value: SyncFromWindow.CUSTOM,
    label: 'Custom Date (UTC)',
    description: 'Backfill records starting from a specific UTC date and time.',
  },
];

export const SYNC_FROM_LABELS: Record<SyncFromWindowValue, string> = {
  ALL: 'All Time',
  LAST_30D: 'Last 30 Days',
  LAST_7D: 'Last 7 Days',
  LAST_24H: 'Last 24 Hours',
  CUSTOM: 'Custom Date',
};

export function hasCompletedInitialSync(entity: ConnectionEntityConfig): boolean {
  return Boolean(entity.lastSyncedAtUtc || entity.checkpointCursor);
}

export function formatBackfillWindowLabel(entity: ConnectionEntityConfig): string {
  if (entity.syncFrom === SyncFromWindow.CUSTOM && entity.syncFromAtUtc) {
    return `Since ${formatLocalTimestamp(entity.syncFromAtUtc)}`;
  }
  const match = INITIAL_SYNC_WINDOW_OPTIONS.find((opt) => opt.value === entity.syncFrom);
  return match ? match.label : 'All Time';
}

export function formatScheduleLabel(entity: ConnectionEntityConfig): string {
  if (entity.syncMode === SyncMode.WEBHOOK) return 'Real-Time Webhook';
  if (entity.syncMode === SyncMode.SCHEDULED) {
    return entity.scheduleInterval
      ? `Scheduled (${formatScheduleBadge(entity.scheduleInterval)})`
      : 'Scheduled Pull';
  }
  return 'Manual';
}

export function parseCustomUtcInput(
  syncFrom: SyncFromWindowValue,
  customUtc: string,
): { readonly ok: true; readonly iso: string | null } | { readonly ok: false; readonly error: string } {
  if (syncFrom !== SyncFromWindow.CUSTOM) {
    return { ok: true, iso: null };
  }
  const parsedMs = customUtc ? Date.parse(`${customUtc}:00Z`) : Number.NaN;
  if (!customUtc || Number.isNaN(parsedMs)) {
    return { ok: false, error: 'Select a valid UTC start date and time.' };
  }
  return { ok: true, iso: new Date(parsedMs).toISOString() };
}

export function buildDiscoveredEntitySaveInputs(
  discoveredItems: readonly DiscoveredEntity[],
  selectedNames: ReadonlySet<string>,
): SaveConnectionEntityInput[] {
  const toSave: SaveConnectionEntityInput[] = [];
  for (const item of discoveredItems) {
    if (
      item.alreadySelected ||
      item.canonicalEntityType === null ||
      !selectedNames.has(item.name)
    ) {
      continue;
    }
    toSave.push({
      sourceEntityName: item.name,
      canonicalEntityType: item.canonicalEntityType,
      isEnabled: true,
      syncMode: SyncMode.MANUAL,
      syncStrategy: SyncStrategy.INCREMENTAL,
      syncFrom: SyncFromWindow.ALL,
      scheduleInterval: null,
      entitySchema: {
        primary_key: item.primaryKey,
        fields: item.fields.map((f) => ({
          name: f.name,
          field_type: f.fieldType,
          nullable: f.nullable,
        })),
      },
    });
  }
  return toSave;
}

export function partitionEntitiesForSync(
  entities: readonly ConnectionEntityConfig[],
  search: string,
  selectedIds: ReadonlySet<string>,
) {
  const q = search.trim().toLowerCase();
  const filtered = q
    ? entities.filter(
        (e) =>
          e.sourceEntityName.toLowerCase().includes(q) ||
          e.canonicalEntityType.toLowerCase().includes(q),
      )
    : entities;
  const pendingInitial = filtered.filter((e) => !hasCompletedInitialSync(e));
  const ongoing = filtered.filter((e) => hasCompletedInitialSync(e));
  const selectablePending = pendingInitial.filter((e) => e.isEnabled);
  const selectableOngoing = ongoing.filter((e) => e.isEnabled);
  const allPendingSelected =
    selectablePending.length > 0 && selectablePending.every((e) => selectedIds.has(e.id));
  const somePendingSelected =
    selectablePending.some((e) => selectedIds.has(e.id)) && !allPendingSelected;
  const allOngoingSelected =
    selectableOngoing.length > 0 && selectableOngoing.every((e) => selectedIds.has(e.id));
  const someOngoingSelected =
    selectableOngoing.some((e) => selectedIds.has(e.id)) && !allOngoingSelected;
  const selectedEnabledCount = entities.filter(
    (e) => e.isEnabled && selectedIds.has(e.id),
  ).length;
  return {
    filtered,
    pendingInitial,
    ongoing,
    selectablePending,
    selectableOngoing,
    allPendingSelected,
    somePendingSelected,
    allOngoingSelected,
    someOngoingSelected,
    selectedEnabledCount,
  };
}

export function buildLatestRunMap(recentRuns: readonly SyncRun[]): ReadonlyMap<string, SyncRun> {
  const map = new Map<string, SyncRun>();
  for (const run of recentRuns) {
    if (!map.has(run.connectionEntityId)) {
      map.set(run.connectionEntityId, run);
    }
  }
  return map;
}

export interface ConnectionEntitySummary {
  readonly total: number;
  readonly enabledCount: number;
  readonly automatedCount: number;
  readonly totalRecords: number;
  readonly activeSyncCount: number;
  readonly failedCount: number;
  readonly latestSyncedIso: string | null;
}

export function computeEntitySummary(
  entities: readonly ConnectionEntityConfig[],
  latestRunByEntityId: ReadonlyMap<string, SyncRun>,
): ConnectionEntitySummary {
  let enabledCount = 0;
  let automatedCount = 0;
  let totalRecords = 0;
  let activeSyncCount = 0;
  let failedCount = 0;
  let latestSyncedIso: string | null = null;
  let latestSyncedMs = 0;

  for (const entity of entities) {
    if (entity.isEnabled) enabledCount += 1;
    if (
      entity.isEnabled &&
      (entity.syncMode === SyncMode.SCHEDULED || entity.syncMode === SyncMode.WEBHOOK)
    ) {
      automatedCount += 1;
    }
    totalRecords += entity.totalRecordsSynced;
    const latestRun = latestRunByEntityId.get(entity.id);
    if (
      latestRun?.status === SyncRunStatus.RUNNING ||
      latestRun?.status === SyncRunStatus.QUEUED
    ) {
      activeSyncCount += 1;
    }
    if (latestRun?.status === SyncRunStatus.FAILED) {
      failedCount += 1;
    }
    if (entity.lastSyncedAtUtc) {
      const ms = Date.parse(entity.lastSyncedAtUtc);
      if (!Number.isNaN(ms) && ms > latestSyncedMs) {
        latestSyncedMs = ms;
        latestSyncedIso = entity.lastSyncedAtUtc;
      }
    }
  }

  return {
    total: entities.length,
    enabledCount,
    automatedCount,
    totalRecords,
    activeSyncCount,
    failedCount,
    latestSyncedIso,
  };
}
