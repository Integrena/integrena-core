import {
  Badge,
  Button,
  formatLocalTimestamp,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Pencil, Trash2 } from 'lucide-react';
import type { PolicyRecord } from '../../../domain';

export interface BuildPolicyColumnsOptions {
  readonly typeLabelMap: ReadonlyMap<string, string>;
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly isDeletePending: boolean;
  readonly onEdit: (policy: PolicyRecord) => void;
  readonly onDelete: (policy: PolicyRecord) => void;
}

export function buildPolicyColumns({
  typeLabelMap,
  canOperate,
  canAdmin,
  isDeletePending,
  onEdit,
  onDelete,
}: BuildPolicyColumnsOptions): ColumnDef<PolicyRecord>[] {
  const columns: ColumnDef<PolicyRecord>[] = [
    {
      accessorKey: 'name',
      header: 'Policy Name',
      cell: ({ row }) => (
        <div>
          <p className="text-sm font-semibold text-foreground">{row.original.name}</p>
          {row.original.description ? (
            <p className="text-xs text-muted-foreground">{row.original.description}</p>
          ) : null}
        </div>
      ),
    },
    {
      accessorKey: 'policyType',
      header: 'Policy Type',
      cell: ({ row }) => (
        <Badge variant="outline">
          {typeLabelMap.get(row.original.policyType) ?? row.original.policyType}
        </Badge>
      ),
    },
    {
      id: 'scope',
      header: 'Scope',
      cell: ({ row }) => {
        const entries = Object.entries(row.original.scopeJson);
        if (entries.length === 0) {
          return <span className="text-xs text-muted-foreground">Global</span>;
        }
        return (
          <div className="flex flex-wrap gap-1">
            {entries.map(([k, v]) => (
              <Badge key={k} variant="secondary" className="font-mono text-[11px]">
                {k}={String(v)}
              </Badge>
            ))}
          </div>
        );
      },
    },
    {
      accessorKey: 'version',
      header: 'Version',
      cell: ({ row }) => <Badge variant="secondary">v{row.original.version}</Badge>,
    },
    {
      accessorKey: 'isActive',
      header: 'Status',
      cell: ({ row }) => (
        <StatusBadge
          tone={row.original.isActive ? StatusTone.HEALTHY : StatusTone.NEUTRAL}
          label={row.original.isActive ? 'Active' : 'Inactive'}
        />
      ),
    },
    {
      accessorKey: 'updatedAtUtc',
      header: 'Last Updated',
      cell: ({ row }) => (
        <span className="text-xs text-muted-foreground">
          {formatLocalTimestamp(row.original.updatedAtUtc)}
        </span>
      ),
    },
  ];

  if (canOperate || canAdmin) {
    columns.push({
      id: 'actions',
      header: '',
      meta: { stopRowClick: true },
      cell: ({ row }) => (
        <div className="flex items-center justify-end gap-1">
          {canOperate ? (
            <Button
              type="button"
              size="icon"
              variant="ghost"
              aria-label={`Edit ${row.original.name}`}
              onClick={() => onEdit(row.original)}
            >
              <Pencil aria-hidden="true" className="h-4 w-4 text-muted-foreground" />
            </Button>
          ) : null}
          {canAdmin ? (
            <Button
              type="button"
              size="icon"
              variant="ghost"
              disabled={isDeletePending}
              aria-label={`Delete ${row.original.name}`}
              onClick={() => onDelete(row.original)}
            >
              <Trash2 aria-hidden="true" className="h-4 w-4 text-muted-foreground" />
            </Button>
          ) : null}
        </div>
      ),
    });
  }

  return columns;
}
