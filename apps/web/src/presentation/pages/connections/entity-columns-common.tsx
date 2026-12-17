import { Checkbox, DataTableColumnHeader } from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import type { ConnectionEntityConfig } from '../../../domain';
import type { CockpitNavigateFn } from '../../shared';

export interface BuildCommonEntityColumnsArgs {
  readonly connectionId: string;
  readonly canOperate: boolean;
  readonly selectAllAriaLabel: string;
  readonly allSelected: boolean;
  readonly someSelected: boolean;
  readonly selectableGroup: readonly ConnectionEntityConfig[];
  readonly selectedEntityIds: ReadonlySet<string>;
  readonly onNavigate: CockpitNavigateFn;
  readonly onToggleSelectGroup: (
    group: readonly ConnectionEntityConfig[],
    allSelected: boolean,
  ) => void;
  readonly onToggleEntitySelection: (entityId: string) => void;
}

export function buildCommonEntityColumns(
  args: BuildCommonEntityColumnsArgs,
): ColumnDef<ConnectionEntityConfig>[] {
  const {
    connectionId,
    canOperate,
    selectAllAriaLabel,
    allSelected,
    someSelected,
    selectableGroup,
    selectedEntityIds,
    onNavigate,
    onToggleSelectGroup,
    onToggleEntitySelection,
  } = args;

  const cols: ColumnDef<ConnectionEntityConfig>[] = [];

  if (canOperate) {
    cols.push({
      id: 'select',
      size: 40,
      meta: { stopRowClick: true },
      header: () => (
        <Checkbox
          checked={allSelected ? true : someSelected ? 'indeterminate' : false}
          onCheckedChange={() => onToggleSelectGroup(selectableGroup, allSelected)}
          aria-label={selectAllAriaLabel}
        />
      ),
      cell: ({ row }) => (
        <Checkbox
          checked={row.original.isEnabled && selectedEntityIds.has(row.original.id)}
          disabled={!row.original.isEnabled}
          onCheckedChange={() => onToggleEntitySelection(row.original.id)}
          aria-label={`Select ${row.original.sourceEntityName}`}
        />
      ),
    });
  }

  cols.push({
    accessorKey: 'sourceEntityName',
    header: ({ column }) => <DataTableColumnHeader column={column} title="Entity" />,
    cell: ({ row }) => {
      const entity = row.original;
      return (
        <button
          type="button"
          onClick={() =>
            onNavigate({
              to: '/connections/$connectionId/entities/$entityId',
              connectionId,
              entityId: entity.id,
            })
          }
          className={`cursor-pointer text-left font-mono text-sm font-semibold transition-colors hover:text-primary hover:underline ${
            entity.isEnabled ? 'text-foreground' : 'text-muted-foreground'
          }`}
        >
          {entity.sourceEntityName}
        </button>
      );
    },
  });

  return cols;
}
