import {
  Button,
  CopyableIdPill,
  DataTable,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ApiProblem } from '@integrena/ui/network';
import type { ColumnDef } from '@tanstack/react-table';
import { ArrowRight, ChevronRight } from 'lucide-react';
import React, { useMemo } from 'react';
import type { WorkflowExecutionSummary } from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, mapOpsStatusTone } from '../../shared';

export interface RecentActivitySectionProps {
  readonly workflows: readonly WorkflowExecutionSummary[];
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onRetry: () => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function RecentActivitySection({
  workflows,
  isLoading,
  problem,
  onRetry,
  onNavigate,
}: RecentActivitySectionProps): React.JSX.Element {
  const activityColumns = useMemo<ColumnDef<WorkflowExecutionSummary>[]>(
    () => [
      {
        accessorKey: 'workflowType',
        header: 'Workflow',
        cell: ({ row }) => (
          <div className="min-w-0">
            <div
              title={row.original.workflowType}
              className="truncate text-xs font-semibold text-foreground"
            >
              {row.original.displayName ?? row.original.workflowType}
            </div>
            <CopyableIdPill value={row.original.workflowId} truncateLength={28} />
          </div>
        ),
      },
      {
        accessorKey: 'status',
        header: 'Status',
        size: 140,
        cell: ({ row }) => (
          <StatusBadge
            label={row.original.status}
            tone={mapOpsStatusTone(row.original.status)}
          />
        ),
      },
      {
        accessorKey: 'taskQueue',
        header: 'Queue',
        size: 160,
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground">{row.original.taskQueue}</span>
        ),
      },
      {
        accessorKey: 'startTimeUtc',
        header: 'Started',
        size: 190,
        cell: ({ row }) =>
          row.original.startTimeUtc ? (
            <div title={formatUtcTimestamp(row.original.startTimeUtc)} className="flex flex-col">
              <span className="font-mono text-xs tabular-nums text-foreground">
                {formatLocalTimestamp(row.original.startTimeUtc)}
              </span>
              <span className="text-xs text-muted-foreground">
                {formatRelativeTime(row.original.startTimeUtc)}
              </span>
            </div>
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          ),
      },
      {
        id: 'open',
        header: () => <span className="sr-only">Inspect</span>,
        size: 48,
        meta: { stopRowClick: true },
        cell: ({ row }) => (
          <div className="flex justify-end">
            <Button
              type="button"
              variant="ghost"
              size="icon"
              className="h-7 w-7 text-muted-foreground"
              aria-label={`Inspect workflow ${row.original.workflowId}`}
              onClick={() =>
                onNavigate({
                  to: '/workflows/$workflowId',
                  workflowId: row.original.workflowId,
                })
              }
            >
              <ChevronRight aria-hidden="true" className="h-4 w-4" />
            </Button>
          </div>
        ),
      },
    ],
    [onNavigate],
  );

  return (
    <section aria-label="Recent Activity" className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-base font-semibold tracking-tight text-foreground">Recent Activity</h2>
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className="h-8 gap-1 text-xs"
          onClick={() => onNavigate({ to: '/workflows' })}
        >
          <span>View all</span>
          <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
        </Button>
      </div>

      <ApiProblemBanner
        problem={problem}
        onRetry={onRetry}
        titlePrefix="Recent Workflow Activity Failed"
      />

      <DataTable
        variant="grid"
        maxHeight="none"
        columns={activityColumns}
        data={workflows}
        getRowId={(wf) => `${wf.workflowId}:${wf.runId}`}
        isLoading={isLoading}
        ariaLabel="Recent workflow activity"
        onRowClick={(wf) =>
          onNavigate({
            to: '/workflows/$workflowId',
            workflowId: wf.workflowId,
          })
        }
        emptyTitle="No recent workflow runs"
      />
    </section>
  );
}
