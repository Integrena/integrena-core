import {
  Badge,
  Button,
  CopyableCodeCell,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { RotateCcw, Square } from 'lucide-react';
import { type SyncRun, SyncRunStatus, type SyncStrategyValue } from '../../../../domain';
import { formatRunDuration, STRATEGY_LABELS, syncRunTone } from './entity-helpers';

export interface BuildEntityRunColumnsArgs {
  readonly canOperate: boolean;
  readonly isEntityEnabled: boolean;
  readonly isStopPending: boolean;
  readonly isSyncPending: boolean;
  readonly onStopSync: () => Promise<void>;
  readonly onSyncNow: (strategyOverride?: SyncStrategyValue) => Promise<void>;
}

export function buildEntityRunColumns({
  canOperate,
  isEntityEnabled,
  isStopPending,
  isSyncPending,
  onStopSync,
  onSyncNow,
}: BuildEntityRunColumnsArgs): ColumnDef<SyncRun>[] {
  return [
    {
      accessorKey: 'id',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Run ID" />,
      cell: ({ row }) => <CopyableCodeCell value={row.original.id} label="Run ID" />,
    },
    {
      accessorKey: 'triggerType',
      header: 'Trigger',
      cell: ({ row }) => (
        <Badge variant="outline" className="text-xs">
          {row.original.triggerType}
        </Badge>
      ),
    },
    {
      accessorKey: 'syncStrategy',
      header: 'Strategy',
      cell: ({ row }) => (
        <span className="text-sm text-foreground">
          {STRATEGY_LABELS[row.original.syncStrategy]}
        </span>
      ),
    },
    {
      accessorKey: 'status',
      header: 'Status',
      cell: ({ row }) => (
        <StatusBadge label={row.original.status} tone={syncRunTone(row.original.status)} />
      ),
    },
    {
      id: 'counts',
      header: 'Fetched / Synced / Failed',
      meta: { cellClassName: 'font-mono text-sm tabular-nums' },
      cell: ({ row }) => (
        <span>
          {row.original.recordsFetched.toLocaleString()} /{' '}
          {row.original.recordsSynced.toLocaleString()} /{' '}
          <span
            className={
              row.original.recordsFailed > 0
                ? 'font-semibold text-status-critical-fg'
                : 'text-muted-foreground'
            }
          >
            {row.original.recordsFailed.toLocaleString()}
          </span>
        </span>
      ),
    },
    {
      accessorKey: 'startedAtUtc',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Started" />,
      cell: ({ row }) => (
        <div title={formatUtcTimestamp(row.original.startedAtUtc)} className="flex flex-col">
          <span className="font-mono text-xs tabular-nums text-foreground">
            {formatLocalTimestamp(row.original.startedAtUtc)}
          </span>
          <span className="text-[11px] text-muted-foreground">
            {formatRelativeTime(row.original.startedAtUtc)}
          </span>
        </div>
      ),
    },
    {
      id: 'duration',
      header: 'Duration',
      cell: ({ row }) => (
        <span className="font-mono text-xs tabular-nums text-muted-foreground">
          {formatRunDuration(row.original.startedAtUtc, row.original.completedAtUtc)}
        </span>
      ),
    },
    {
      id: 'runActions',
      header: () => <span className="sr-only">Actions</span>,
      meta: { stopRowClick: true, cellClassName: 'text-right' },
      cell: ({ row }) => {
        const run = row.original;
        const isRunActive =
          run.status === SyncRunStatus.QUEUED || run.status === SyncRunStatus.RUNNING;
        if (!canOperate) return null;
        if (isRunActive) {
          return (
            <Button
              type="button"
              size="sm"
              variant="destructiveGhost"
              aria-label={`Stop sync run ${run.id}`}
              disabled={isStopPending}
              onClick={() => void onStopSync()}
              className="gap-1.5"
            >
              <Square aria-hidden="true" className="h-3 w-3" />
              <span>Stop</span>
            </Button>
          );
        }
        if (run.status === SyncRunStatus.FAILED) {
          return (
            <Button
              type="button"
              size="sm"
              variant="outline"
              aria-label={`Retry sync run ${run.id}`}
              disabled={isSyncPending || !isEntityEnabled}
              onClick={() => void onSyncNow(run.syncStrategy)}
              className="gap-1.5"
            >
              <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Retry</span>
            </Button>
          );
        }
        return null;
      },
    },
  ];
}
