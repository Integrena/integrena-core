import { Badge, Button } from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Trash2 } from 'lucide-react';
import { type WebhookEventRoute, WebhookPayloadSemantic } from '../../../domain';

export interface BuildWebhookRouteColumnsOptions {
  readonly canOperate: boolean;
  readonly isDeletePending: boolean;
  readonly onDeleteRoute: (route: WebhookEventRoute) => void;
}

export function buildWebhookRouteColumns({
  canOperate,
  isDeletePending,
  onDeleteRoute,
}: BuildWebhookRouteColumnsOptions): ColumnDef<WebhookEventRoute>[] {
  const columns: ColumnDef<WebhookEventRoute>[] = [
    {
      accessorKey: 'eventPattern',
      header: 'Event Pattern',
      cell: ({ row }) => (
        <span className="font-mono text-xs font-semibold text-foreground">
          {row.original.eventPattern}
        </span>
      ),
    },
    {
      accessorKey: 'payloadSemantic',
      header: 'Kind',
      cell: ({ row }) => (
        <Badge
          variant={
            row.original.payloadSemantic === WebhookPayloadSemantic.COMMAND
              ? 'default'
              : 'secondary'
          }
        >
          {row.original.payloadSemantic}
        </Badge>
      ),
    },
    {
      accessorKey: 'dispatchMode',
      header: 'Dispatch Mode',
      cell: ({ row }) => (
        <Badge variant="outline">{row.original.dispatchMode.replaceAll('_', ' ')}</Badge>
      ),
    },
    {
      accessorKey: 'targetRef',
      header: 'Target Workflow / Entity',
      cell: ({ row }) => (
        <span className="font-mono text-xs text-foreground">{row.original.targetRef}</span>
      ),
    },
    {
      accessorKey: 'correlationKeyPath',
      header: 'Correlation Path',
      cell: ({ row }) => (
        <span className="font-mono text-xs text-muted-foreground">
          {row.original.correlationKeyPath ?? '—'}
        </span>
      ),
    },
  ];

  if (canOperate) {
    columns.push({
      id: 'actions',
      header: '',
      meta: { stopRowClick: true },
      cell: ({ row }) => (
        <Button
          type="button"
          size="icon"
          variant="ghost"
          disabled={isDeletePending}
          aria-label={`Delete route ${row.original.eventPattern}`}
          onClick={() => onDeleteRoute(row.original)}
        >
          <Trash2 aria-hidden="true" className="h-4 w-4 text-muted-foreground" />
        </Button>
      ),
    });
  }

  return columns;
}
