import {
  Badge,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import type { WorkflowExecutionSummary } from '../../../domain';
import { formatDurationCompact, mapOpsStatusTone } from '../../shared';
import { formatCategoryLabel } from './workflow-helpers';

export function buildWorkflowRunColumns(): ColumnDef<WorkflowExecutionSummary>[] {
  return [
    {
      accessorKey: 'workflowType',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
      cell: ({ row }) => {
        const run = row.original;
        const primaryName = run.displayName ?? run.workflowType;
        return (
          <div className="min-w-0 max-w-[320px] space-y-0.5">
            <div
              title={`${primaryName} (${run.workflowType})`}
              className="truncate text-xs font-semibold text-foreground"
            >
              {primaryName}
            </div>
            {run.targetSummary ? (
              <div title={run.workflowId} className="truncate text-xs text-muted-foreground">
                {run.targetSummary}
              </div>
            ) : null}
          </div>
        );
      },
    },
    {
      accessorKey: 'category',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Category" />,
      cell: ({ row }) => (
        <Badge variant="outline" className="text-xs">
          {formatCategoryLabel(row.original.category)}
        </Badge>
      ),
    },
    {
      accessorKey: 'triggerLabel',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Trigger" />,
      cell: ({ row }) => (
        <Badge variant="secondary" className="text-xs font-normal">
          {row.original.triggerLabel ?? 'Event'}
        </Badge>
      ),
    },
    {
      accessorKey: 'status',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
      cell: ({ row }) => (
        <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
      ),
    },
    {
      accessorKey: 'taskQueue',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Queue" />,
      cell: ({ row }) => (
        <Badge variant="outline" className="font-mono text-xs">
          {row.original.taskQueue}
        </Badge>
      ),
    },
    {
      accessorKey: 'startTimeUtc',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Started" />,
      cell: ({ row }) => (
        <div title={formatUtcTimestamp(row.original.startTimeUtc)} className="flex flex-col">
          <span className="font-mono text-xs tabular-nums text-foreground">
            {formatLocalTimestamp(row.original.startTimeUtc)}
          </span>
          <span className="text-[11px] text-muted-foreground">
            {formatRelativeTime(row.original.startTimeUtc)}
          </span>
        </div>
      ),
    },
    {
      accessorKey: 'executionDurationMs',
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Duration" align="right" />
      ),
      meta: { cellClassName: 'text-right font-mono text-xs tabular-nums' },
      cell: ({ row }) => formatDurationCompact(row.original.executionDurationMs),
    },
  ];
}
