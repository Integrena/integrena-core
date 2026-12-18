import {
  Badge,
  Button,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Pause, Play, Zap } from 'lucide-react';
import type { WorkflowScheduleSummary } from '../../../domain';
import { mapOpsStatusTone } from '../../shared';
import { formatCategoryLabel } from './workflow-helpers';

export interface BuildWorkflowScheduleColumnsArgs {
  readonly canOperate: boolean;
  readonly isTriggerPending: boolean;
  readonly triggeringScheduleId: string | undefined;
  readonly onRequestTrigger: (schedule: WorkflowScheduleSummary) => void;
  readonly onRequestPause: (schedule: WorkflowScheduleSummary) => void;
  readonly onRequestUnpause: (schedule: WorkflowScheduleSummary) => void;
}

export function buildWorkflowScheduleColumns({
  canOperate,
  isTriggerPending,
  triggeringScheduleId,
  onRequestTrigger,
  onRequestPause,
  onRequestUnpause,
}: BuildWorkflowScheduleColumnsArgs): ColumnDef<WorkflowScheduleSummary>[] {
  return [
    {
      accessorKey: 'displayName',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Schedule" />,
      cell: ({ row }) => {
        const sched = row.original;
        const primaryName = sched.displayName ?? sched.workflowType;
        return (
          <div className="min-w-0 max-w-[320px] space-y-0.5">
            <div
              title={`${primaryName} (${sched.scheduleId})`}
              className="truncate text-xs font-semibold text-foreground"
            >
              {primaryName}
            </div>
            {sched.targetSummary ? (
              <div className="truncate text-xs text-muted-foreground">{sched.targetSummary}</div>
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
      accessorKey: 'cadenceLabel',
      header: 'Cadence',
      cell: ({ row }) => (
        <Badge variant="outline" className="font-mono text-xs">
          {row.original.cadenceLabel}
        </Badge>
      ),
    },
    {
      accessorKey: 'paused',
      header: ({ column }) => <DataTableColumnHeader column={column} title="State" />,
      cell: ({ row }) => (
        <StatusBadge
          label={row.original.paused ? 'PAUSED' : 'ACTIVE'}
          tone={mapOpsStatusTone(row.original.paused ? 'PAUSED' : 'ACTIVE')}
        />
      ),
    },
    {
      accessorKey: 'nextActionUtc',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Next Run" />,
      cell: ({ row }) => (
        <span
          title={
            row.original.nextActionUtc ? formatUtcTimestamp(row.original.nextActionUtc) : undefined
          }
          className="font-mono text-xs tabular-nums text-foreground"
        >
          {row.original.nextActionUtc ? formatLocalTimestamp(row.original.nextActionUtc) : 'Paused'}
        </span>
      ),
    },
    {
      id: 'controls',
      header: () => <span className="sr-only">Controls</span>,
      meta: { stopRowClick: true, cellClassName: 'text-right' },
      cell: ({ row }) => {
        const sched = row.original;
        return (
          <div className="inline-flex items-center justify-end gap-1.5">
            <Button
              type="button"
              variant="outline"
              size="xs"
              className="gap-1"
              disabled={!canOperate || (isTriggerPending && triggeringScheduleId === sched.scheduleId)}
              onClick={() => onRequestTrigger(sched)}
            >
              <Zap aria-hidden="true" className="h-3 w-3" />
              <span>Trigger Now</span>
            </Button>
            {sched.paused ? (
              <Button
                type="button"
                variant="secondary"
                size="xs"
                className="gap-1"
                disabled={!canOperate}
                onClick={() => onRequestUnpause(sched)}
              >
                <Play aria-hidden="true" className="h-3 w-3" />
                <span>Resume</span>
              </Button>
            ) : (
              <Button
                type="button"
                variant="ghost"
                size="xs"
                className="gap-1"
                disabled={!canOperate}
                onClick={() => onRequestPause(sched)}
              >
                <Pause aria-hidden="true" className="h-3 w-3" />
                <span>Pause</span>
              </Button>
            )}
          </div>
        );
      },
    },
  ];
}
