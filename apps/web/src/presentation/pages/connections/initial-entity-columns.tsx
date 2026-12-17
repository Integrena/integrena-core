import {
  Button,
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Eye, Loader2, MoreHorizontal, Pause, Play, Square, Trash2 } from 'lucide-react';
import React from 'react';
import { type ConnectionEntityConfig, type SyncRun, SyncRunStatus } from '../../../domain';
import type { CockpitNavigateFn } from '../../shared';
import { buildCommonEntityColumns } from './entity-columns-common';
import { formatBackfillWindowLabel } from './entity-sync-helpers';

export interface BuildInitialEntityColumnsArgs {
  readonly connectionId: string;
  readonly canOperate: boolean;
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
  readonly onOpenInitialSync: (entity: ConnectionEntityConfig) => void;
  readonly onStopEntity: (entity: ConnectionEntityConfig) => Promise<void>;
  readonly onToggleEntityEnabled: (entity: ConnectionEntityConfig) => void;
  readonly onRequestRemove: (entity: ConnectionEntityConfig) => void;
}

export function buildInitialEntityColumns(
  args: BuildInitialEntityColumnsArgs,
): ColumnDef<ConnectionEntityConfig>[] {
  const {
    connectionId,
    canOperate,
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
    onOpenInitialSync,
    onStopEntity,
    onToggleEntityEnabled,
    onRequestRemove,
  } = args;

  const cols: ColumnDef<ConnectionEntityConfig>[] = buildCommonEntityColumns({
    connectionId,
    canOperate,
    selectAllAriaLabel: 'Select all entities pending initial sync',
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
      id: 'backfillWindow',
      header: 'Backfill Window',
      cell: ({ row }) => (
        <span className="text-xs text-muted-foreground">
          {formatBackfillWindowLabel(row.original)}
        </span>
      ),
    },
    {
      id: 'initialStatus',
      header: 'Status',
      cell: ({ row }) => {
        const entity = row.original;
        const latestRun = latestRunByEntityId.get(entity.id);
        const isSyncing =
          syncingEntityId === entity.id ||
          latestRun?.status === SyncRunStatus.RUNNING ||
          latestRun?.status === SyncRunStatus.QUEUED;

        let badge: React.JSX.Element;
        let tooltip: string;

        if (!entity.isEnabled) {
          badge = <StatusBadge label="PAUSED" tone={StatusTone.NEUTRAL} />;
          tooltip = 'Entity is paused — use ⋯ → Resume Entity to re-enable syncing';
        } else if (isSyncing) {
          badge = <StatusBadge label="SYNCING" tone={StatusTone.REPLAY} />;
          tooltip = 'Initial backfill in progress — status refreshes automatically';
        } else if (latestRun?.status === SyncRunStatus.FAILED) {
          badge = <StatusBadge label="FAILED" tone={StatusTone.CRITICAL} />;
          tooltip = latestRun.errorDetail ?? 'Initial sync failed — click Retry Initial Sync';
        } else if (latestRun?.status === SyncRunStatus.CANCELED) {
          badge = <StatusBadge label="STOPPED" tone={StatusTone.NEUTRAL} />;
          tooltip = 'Initial sync was stopped before completing';
        } else {
          badge = <StatusBadge label="NOT SYNCED" tone={StatusTone.NEUTRAL} />;
          tooltip = 'Click Initial Sync to run the one-time historical backfill';
        }

        return <div title={tooltip}>{badge}</div>;
      },
    },
    {
      id: 'initialActions',
      header: 'Action',
      meta: { stopRowClick: true },
      cell: ({ row }) => {
        const entity = row.original;
        const latestRun = latestRunByEntityId.get(entity.id);
        const isSyncing =
          syncingEntityId === entity.id ||
          latestRun?.status === SyncRunStatus.RUNNING ||
          latestRun?.status === SyncRunStatus.QUEUED;
        const isFailed = latestRun?.status === SyncRunStatus.FAILED;

        return (
          <div className="flex items-center gap-1.5">
            {canOperate ? (
              <Button
                type="button"
                variant="default"
                size="sm"
                disabled={isSyncing || !entity.isEnabled || isSyncingSelected}
                onClick={() => onOpenInitialSync(entity)}
                className="h-7 gap-1 px-2.5 text-xs"
              >
                {isSyncing ? (
                  <Loader2 aria-hidden="true" className="h-3 w-3 animate-spin" />
                ) : (
                  <Play aria-hidden="true" className="h-3 w-3" />
                )}
                <span>
                  {isSyncing ? 'Syncing' : isFailed ? 'Retry Initial Sync' : 'Initial Sync'}
                </span>
              </Button>
            ) : null}

            {canOperate && isSyncing ? (
              <Button
                type="button"
                variant="destructiveGhost"
                size="sm"
                disabled={isStopPending}
                aria-label={`Stop sync for ${entity.sourceEntityName}`}
                onClick={() => void onStopEntity(entity)}
                className="h-7 gap-1 px-2.5 text-xs"
              >
                <Square aria-hidden="true" className="h-2.5 w-2.5" />
                <span>Stop</span>
              </Button>
            ) : null}

            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  aria-label={`More actions for ${entity.sourceEntityName}`}
                  className="h-7 w-7 p-0 text-foreground"
                >
                  <MoreHorizontal aria-hidden="true" className="h-4 w-4" />
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end" className="w-56">
                <DropdownMenuItem
                  onSelect={() =>
                    onNavigate({
                      to: '/connections/$connectionId/entities/$entityId',
                      connectionId,
                      entityId: entity.id,
                    })
                  }
                >
                  <Eye aria-hidden="true" className="mr-2 h-4 w-4" />
                  <span>View Entity Details</span>
                </DropdownMenuItem>
                {canOperate ? (
                  <DropdownMenuItem onSelect={() => onToggleEntityEnabled(entity)}>
                    {entity.isEnabled ? (
                      <>
                        <Pause aria-hidden="true" className="mr-2 h-4 w-4" />
                        <span>Pause Entity</span>
                      </>
                    ) : (
                      <>
                        <Play aria-hidden="true" className="mr-2 h-4 w-4" />
                        <span>Resume Entity</span>
                      </>
                    )}
                  </DropdownMenuItem>
                ) : null}
                {canOperate ? (
                  <>
                    <DropdownMenuSeparator />
                    <DropdownMenuItem
                      className="text-destructive focus:text-destructive"
                      onSelect={() => onRequestRemove(entity)}
                    >
                      <Trash2 aria-hidden="true" className="mr-2 h-4 w-4" />
                      <span>Remove Entity</span>
                    </DropdownMenuItem>
                  </>
                ) : null}
              </DropdownMenuContent>
            </DropdownMenu>
          </div>
        );
      },
    },
  );

  return cols;
}
