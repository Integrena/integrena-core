import type { Column } from '@tanstack/react-table';
import { ArrowDown, ArrowUp, ArrowUpDown } from 'lucide-react';
import { cn } from '../../lib/utils';

export interface DataTableColumnHeaderProps<TData, TValue> {
  readonly column: Column<TData, TValue>;
  readonly label: string;
  readonly className?: string;
}

export function DataTableColumnHeader<TData, TValue>({
  column,
  label,
  className,
}: DataTableColumnHeaderProps<TData, TValue>) {
  const sorted = column.getIsSorted();
  return (
    <button
      type="button"
      onClick={() => column.toggleSorting(sorted === 'asc')}
      className={cn(
        'group -ml-1.5 inline-flex items-center gap-1 rounded px-1.5 py-0.5 text-left text-[11px] font-medium uppercase tracking-wider text-muted-foreground transition-colors hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
        className,
      )}
    >
      <span>{label}</span>
      {sorted === 'asc' ? (
        <ArrowUp aria-hidden="true" className="h-3 w-3 text-foreground" />
      ) : sorted === 'desc' ? (
        <ArrowDown aria-hidden="true" className="h-3 w-3 text-foreground" />
      ) : (
        <ArrowUpDown
          aria-hidden="true"
          className="h-3 w-3 opacity-35 transition-opacity group-hover:opacity-80"
        />
      )}
    </button>
  );
}
