import { Badge, Button, DataTableColumnHeader, StatusBadge } from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { RotateCcw } from 'lucide-react';
import {
  NotificationChannel,
  type NotificationDeliveryItem,
  NotificationDeliveryStatus,
} from '../../../domain';
import { mapOpsStatusTone } from '../../shared';

export interface BuildNotificationDeliveryColumnsArgs {
  readonly canOperate: boolean;
  readonly onRequestRetry: (delivery: NotificationDeliveryItem) => void;
}

export function buildNotificationDeliveryColumns({
  canOperate,
  onRequestRetry,
}: BuildNotificationDeliveryColumnsArgs): ColumnDef<NotificationDeliveryItem>[] {
  return [
    {
      accessorKey: 'routeName',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Route" />,
      cell: ({ row }) => (
        <span className="text-xs font-semibold text-foreground">{row.original.routeName}</span>
      ),
    },
    {
      accessorKey: 'channel',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Channel" />,
      cell: ({ row }) => (
        <Badge variant="outline" className="font-mono text-xs">
          {row.original.channel}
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
      accessorKey: 'httpStatus',
      header: ({ column }) => <DataTableColumnHeader column={column} title="HTTP" align="right" />,
      meta: { cellClassName: 'text-right font-mono text-xs tabular-nums' },
      cell: ({ row }) => row.original.httpStatus ?? '—',
    },
    {
      accessorKey: 'attemptCount',
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Attempts" align="right" />
      ),
      meta: { cellClassName: 'text-right font-mono text-xs tabular-nums' },
      cell: ({ row }) => row.original.attemptCount,
    },
    {
      id: 'error',
      header: 'Error / Detail',
      cell: ({ row }) => (
        <span
          title={row.original.errorMessage ?? row.original.errorCode ?? undefined}
          className="block max-w-[280px] truncate text-xs text-muted-foreground"
        >
          {row.original.errorMessage ?? row.original.errorCode ?? '—'}
        </span>
      ),
    },
    {
      id: 'action',
      header: () => <span className="sr-only">Action</span>,
      meta: { stopRowClick: true, cellClassName: 'text-right' },
      cell: ({ row }) => {
        const d = row.original;
        if (
          d.status !== NotificationDeliveryStatus.FAILED ||
          d.channel === NotificationChannel.IN_APP
        ) {
          return null;
        }
        return (
          <Button
            type="button"
            variant="outline"
            size="xs"
            className="gap-1"
            disabled={!canOperate}
            onClick={() => onRequestRetry(d)}
          >
            <RotateCcw aria-hidden="true" className="h-3 w-3" />
            Retry
          </Button>
        );
      },
    },
  ];
}
