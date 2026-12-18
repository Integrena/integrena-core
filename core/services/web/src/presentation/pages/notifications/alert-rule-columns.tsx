import {
  Badge,
  Button,
  DataTableColumnHeader,
  StatusBadge,
  StatusSwitchCell,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Pencil, Trash2 } from 'lucide-react';
import type { NotificationRouteItem } from '../../../domain';
import { mapOpsStatusTone } from '../../shared';

export interface BuildAlertRuleColumnsArgs {
  readonly canAdmin: boolean;
  readonly isUpsertPending: boolean;
  readonly onToggleEnabled: (route: NotificationRouteItem, nextEnabled: boolean) => void;
  readonly onEdit: (route: NotificationRouteItem) => void;
  readonly onRequestDelete: (route: NotificationRouteItem) => void;
}

export function buildAlertRuleColumns({
  canAdmin,
  isUpsertPending,
  onToggleEnabled,
  onEdit,
  onRequestDelete,
}: BuildAlertRuleColumnsArgs): ColumnDef<NotificationRouteItem>[] {
  return [
    {
      accessorKey: 'name',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Rule Name" />,
      cell: ({ row }) => (
        <span className="text-xs font-semibold text-foreground">{row.original.name}</span>
      ),
    },
    {
      accessorKey: 'eventType',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Event Type" />,
      cell: ({ row }) => <span className="font-mono text-xs">{row.original.eventType}</span>,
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
      accessorKey: 'minSeverity',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Min Severity" />,
      cell: ({ row }) => (
        <StatusBadge
          label={row.original.minSeverity}
          tone={mapOpsStatusTone(row.original.minSeverity)}
        />
      ),
    },
    {
      accessorKey: 'cooldownSeconds',
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Cooldown" align="right" />
      ),
      meta: { cellClassName: 'text-right font-mono text-xs tabular-nums' },
      cell: ({ row }) => `${row.original.cooldownSeconds}s`,
    },
    {
      accessorKey: 'enabled',
      header: 'Enabled',
      meta: { stopRowClick: true },
      cell: ({ row }) => (
        <StatusSwitchCell
          checked={row.original.enabled}
          disabled={!canAdmin || isUpsertPending}
          label={`Toggle rule ${row.original.name}`}
          activeLabel="On"
          inactiveLabel="Off"
          onToggle={(checked) => onToggleEnabled(row.original, checked)}
        />
      ),
    },
    {
      accessorKey: 'nonSuppressible',
      header: 'Policy',
      cell: ({ row }) =>
        row.original.nonSuppressible ? (
          <Badge variant="destructive" className="text-xs">
            Non-Suppressible
          </Badge>
        ) : (
          <Badge variant="secondary" className="text-xs">
            Standard
          </Badge>
        ),
    },
    ...(canAdmin
      ? [
          {
            id: 'actions',
            header: () => <span className="sr-only">Actions</span>,
            meta: { stopRowClick: true, cellClassName: 'text-right' },
            cell: ({ row }: { readonly row: { readonly original: NotificationRouteItem } }) => {
              const r = row.original;
              return (
                <div className="inline-flex items-center justify-end gap-1">
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    aria-label={`Edit rule ${r.name}`}
                    onClick={() => onEdit(r)}
                  >
                    <Pencil aria-hidden="true" className="h-3.5 w-3.5" />
                  </Button>
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    className="text-destructive hover:bg-destructive/10 hover:text-destructive"
                    aria-label={`Delete rule ${r.name}`}
                    onClick={() => onRequestDelete(r)}
                  >
                    <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
                  </Button>
                </div>
              );
            },
          } satisfies ColumnDef<NotificationRouteItem>,
        ]
      : []),
  ];
}
