import {
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Database } from 'lucide-react';
import React from 'react';
import {
  type ConnectionEntityConfig,
  SyncMode,
  type SyncRun,
  SyncRunStatus,
  type SyncStrategyValue,
} from '../../../domain';
import {
  type CockpitNavigateFn,
  computeNextSyncLabel,
  formatScheduleBadge,
} from '../../shared';
import { buildCommonEntityColumns } from './entity-columns-common';
import { OngoingEntityActionsCell } from './OngoingEntityActionsCell';

export interface BuildOngoingEntityColumnsArgs {
  readonly connectionId: string;
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly allSelected: boolean;
  readonly someSelected: boolean;
  readonly selectableGroup: readonly ConnectionEntityConfig[];
  readonly selectedEntityIds: ReadonlySet<string>;
  readonly latestRunByEntityId: ReadonlyMap<string, SyncRun>;
  readonly syncingEntityId: string | null;
  readonly isSyncingSelected: boolean;
  readonly isStopPending: boolean;
  readonly onNavigate: CockpitNavigateFn;
  readonly onToggleSelectGroup: (
    group: readonly ConnectionEntityConfig[],
    allSelected: boolean,
  ) => void;
  readonly onToggleEntitySelection: (entityId: string) => void;
  readonly onOpenOngoingSync: (entity: ConnectionEntityConfig) => void;
  readonly onSyncEntityNow: (
    entity: ConnectionEntityConfig,
    strategyOverride?: SyncStrategyValue,
  ) => Promise<boolean>;
  readonly onStopEntity: (entity: ConnectionEntityConfig) => Promise<void>;
  readonly onToggleEntityEnabled: (entity: ConnectionEntityConfig) => void;
  readonly onRequestReset: (entity: ConnectionEntityConfig) => void;
  readonly onRequestRemove: (entity: ConnectionEntityConfig) => void;
}

export function buildOngoingEntityColumns(
  args: BuildOngoingEntityColumnsArgs,
): ColumnDef<ConnectionEntityConfig>[] {
  const {
    connectionId,
    canOperate,
    canAdmin,
    allSelected,
    someSelected,
    selectableGroup,
    selectedEntityIds,
    latestRunByEntityId,
    syncingEntityId,
    isSyncingSelected,
    isStopPending,
    onNavigate,
    onToggleSelectGroup,
    onToggleEntitySelection,
    onOpenOngoingSync,
    onSyncEntityNow,
    onStopEntity,
    onToggleEntityEnabled,
    onRequestReset,
    onRequestRemove,
  } = args;

  const cols: ColumnDef<ConnectionEntityConfig>[] = buildCommonEntityColumns({
    connectionId,
    canOperate,
    selectAllAriaLabel: 'Select all active entities',
    allSelected,
    someSelected,
    selectableGroup,
    selectedEntityIds,
    onNavigate,
    onToggleSelectGroup,
    onToggleEntitySelection,
  });

  cols.push(
    {
      id: 'ongoingSync',
      header: 'Ongoing Sync',
      cell: ({ row }) => {
        const entity = row.original;
        const latestRun = latestRunByEntityId.get(entity.id);
        const isSyncing =
          syncingEntityId === entity.id ||
          latestRun?.status === SyncRunStatus.RUNNING ||
          latestRun?.status === SyncRunStatus.QUEUED;
        const nextSyncLabel = computeNextSyncLabel(entity);

        let badge: React.JSX.Element;
        let subtitle: string | null = null;
        let tooltip: string;

        if (!entity.isEnabled) {
          badge = <StatusBadge label="PAUSED" tone={StatusTone.NEUTRAL} />;
          tooltip = 'Entity is paused — use ⋯ → Resume Entity to re-enable syncing';
        } else if (isSyncing) {
          badge = <StatusBadge label="SYNCING" tone={StatusTone.REPLAY} />;
          tooltip = 'Ongoing sync run in progress — status refreshes automatically';
        } else if (latestRun?.status === SyncRunStatus.FAILED) {
          badge = <StatusBadge label="FAILED" tone={StatusTone.CRITICAL} />;
          tooltip = latestRun.errorDetail ?? 'Last sync run failed';
        } else if (latestRun?.status === SyncRunStatus.PARTIAL) {
          badge = <StatusBadge label="PARTIAL" tone={StatusTone.WARNING} />;
          tooltip = 'Last sync completed with partial records';
        } else if (entity.syncMode === SyncMode.SCHEDULED) {
          badge = (
            <StatusBadge
              label={formatScheduleBadge(entity.scheduleInterval)}
              tone={StatusTone.HEALTHY}
            />
          );
          subtitle = nextSyncLabel;
          tooltip = nextSyncLabel
            ? `Scheduled incremental pull · ${nextSyncLabel}`
            : 'Scheduled incremental pull active';
        } else if (entity.syncMode === SyncMode.WEBHOOK) {
          badge = <StatusBadge label="Real-Time Webhook" tone={StatusTone.HEALTHY} />;
          tooltip = 'Receiving real-time HMAC-signed webhook updates';
        } else {
          badge = <StatusBadge label="Manual" tone={StatusTone.NEUTRAL} />;
          tooltip = 'Initial sync complete — click Automate Sync for scheduled or webhook updates';
        }

        return (
          <div title={tooltip} className="flex flex-wrap items-center gap-2">
            {badge}
            {subtitle ? (
              <span className="text-xs tabular-nums text-muted-foreground">{subtitle}</span>
            ) : null}
          </div>
        );
      },
    },
    {
      accessorKey: 'totalRecordsSynced',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Records" />,
      meta: { stopRowClick: true, cellClassName: 'text-right' },
      cell: ({ row }) => {
        const entity = row.original;
        return (
          <button
            type="button"
            onClick={() =>
              onNavigate({
                to: '/connections/$connectionId/entities/$entityId',
                connectionId,
                entityId: entity.id,
              })
            }
            aria-label={`View ${entity.totalRecordsSynced} synced records for ${entity.sourceEntityName}`}
            className="inline-flex cursor-pointer items-center gap-1 rounded px-1.5 py-0.5 font-mono text-sm tabular-nums text-foreground transition-colors hover:bg-muted hover:text-primary"
          >
            <Database aria-hidden="true" className="h-3.5 w-3.5 text-muted-foreground" />
            <span>{entity.totalRecordsSynced.toLocaleString()}</span>
          </button>
        );
      },
    },
    {
      accessorKey: 'lastSyncedAtUtc',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Last Sync" />,
      cell: ({ row }) => {
        const entity = row.original;
        if (!entity.lastSyncedAtUtc) {
          return <span className="text-xs text-muted-foreground">Never</span>;
        }
        return (
          <div title={formatUtcTimestamp(entity.lastSyncedAtUtc)} className="flex flex-col">
            <span className="font-mono text-xs tabular-nums text-foreground">
              {formatLocalTimestamp(entity.lastSyncedAtUtc)}
            </span>
            <span className="text-[11px] text-muted-foreground">
              {formatRelativeTime(entity.lastSyncedAtUtc)}
            </span>
          </div>
        );
      },
    },
    {
      id: 'ongoingActions',
      header: 'Action',
      meta: { stopRowClick: true },
      cell: ({ row }) => {
        const entity = row.original;
        const latestRun = latestRunByEntityId.get(entity.id);
        const isSyncing =
          syncingEntityId === entity.id ||
          latestRun?.status === SyncRunStatus.RUNNING ||
          latestRun?.status === SyncRunStatus.QUEUED;
        return (
          <OngoingEntityActionsCell
            connectionId={connectionId}
            entity={entity}
            canOperate={canOperate}
            canAdmin={canAdmin}
            isSyncing={isSyncing}
            isSyncingSelected={isSyncingSelected}
            isStopPending={isStopPending}
            onNavigate={onNavigate}
            onOpenOngoingSync={onOpenOngoingSync}
            onSyncEntityNow={onSyncEntityNow}
            onStopEntity={onStopEntity}
            onToggleEntityEnabled={onToggleEntityEnabled}
            onRequestReset={onRequestReset}
            onRequestRemove={onRequestRemove}
          />
        );
      },
    },
  );

  return cols;
}
