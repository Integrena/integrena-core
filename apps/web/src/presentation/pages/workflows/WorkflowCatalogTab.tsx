import {
  type ApiProblem,
  Badge,
  Button,
  DataTable,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { ArrowRight, Layers } from 'lucide-react';
import React, { useMemo } from 'react';
import type { WorkflowCatalogItem } from '../../../domain';
import { ApiProblemBanner, mapOpsStatusTone } from '../../shared';
import { formatCategoryLabel, formatTriggerKindLabel } from './workflow-helpers';

export interface WorkflowCatalogTabProps {
  readonly items: readonly WorkflowCatalogItem[];
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onRetry: () => void;
  readonly onSelectWorkflowType: (workflowType: string) => void;
}

export function WorkflowCatalogTab({
  items,
  isLoading,
  problem,
  onRetry,
  onSelectWorkflowType,
}: WorkflowCatalogTabProps): React.JSX.Element {
  const columns = useMemo<ColumnDef<WorkflowCatalogItem>[]>(
    () => [
      {
        accessorKey: 'displayName',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
        cell: ({ row }) => (
          <div className="max-w-md space-y-0.5">
            <div
              title={row.original.workflowType}
              className="text-xs font-semibold text-foreground"
            >
              {row.original.displayName}
            </div>
            <p className="line-clamp-1 text-xs text-muted-foreground">
              {row.original.description}
            </p>
          </div>
        ),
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
        accessorKey: 'triggerKind',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Trigger" />,
        cell: ({ row }) => (
          <Badge variant="secondary" className="text-xs font-normal">
            {formatTriggerKindLabel(row.original.triggerKind)}
          </Badge>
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
        id: 'latestRun',
        header: 'Latest Run',
        cell: ({ row }) => {
          const item = row.original;
          if (!item.latestRunStatus) {
            return <span className="text-xs text-muted-foreground">No runs yet</span>;
          }
          return (
            <div className="flex flex-col gap-0.5">
              <StatusBadge
                label={item.latestRunStatus}
                tone={mapOpsStatusTone(item.latestRunStatus)}
              />
              {item.latestRunStartedAtUtc ? (
                <span
                  title={formatUtcTimestamp(item.latestRunStartedAtUtc)}
                  className="font-mono text-[11px] tabular-nums text-muted-foreground"
                >
                  {formatLocalTimestamp(item.latestRunStartedAtUtc)}
                </span>
              ) : null}
            </div>
          );
        },
      },
      {
        id: 'viewRuns',
        header: () => <span className="sr-only">View Runs</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-1"
            onClick={() => onSelectWorkflowType(row.original.workflowType)}
          >
            <span>View Runs</span>
            <ArrowRight aria-hidden="true" className="h-3 w-3" />
          </Button>
        ),
      },
    ],
    [onSelectWorkflowType],
  );

  return (
    <div className="space-y-4">
      <ApiProblemBanner problem={problem} onRetry={onRetry} />
      <DataTable
        variant="grid"
        columns={columns}
        data={items}
        getRowId={(item) => item.workflowType}
        isLoading={isLoading}
        ariaLabel="Registered workflows catalog"
        onRowClick={(item) => onSelectWorkflowType(item.workflowType)}
        emptyIcon={<Layers aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No workflows registered"
      />
    </div>
  );
}
