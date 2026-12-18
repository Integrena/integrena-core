import { Search, X } from 'lucide-react';
import type React from 'react';
import { Button } from './button';
import { Input } from './input';

export interface DataTableToolbarProps {
  readonly searchValue?: string;
  readonly onSearchChange?: (value: string) => void;
  readonly searchPlaceholder?: string;
  readonly searchAriaLabel?: string;
  readonly filterSlot?: React.ReactNode;
  readonly hasActiveFilters?: boolean;
  readonly onClearFilters?: () => void;
  readonly rightSlot?: React.ReactNode;
  readonly disabled?: boolean;
}

export function DataTableToolbar({
  searchValue,
  onSearchChange,
  searchPlaceholder = 'Search…',
  searchAriaLabel = 'Search table',
  filterSlot,
  hasActiveFilters = false,
  onClearFilters,
  rightSlot,
  disabled = false,
}: DataTableToolbarProps) {
  if (!onSearchChange && !filterSlot && !rightSlot) {
    return null;
  }

  return (
    <div className="flex flex-col gap-2.5 sm:flex-row sm:items-center sm:justify-between">
      <div className="flex flex-wrap items-center gap-2">
        {onSearchChange ? (
          <div className="relative w-full sm:w-64">
            <Search
              aria-hidden="true"
              className="pointer-events-none absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground"
            />
            <Input
              value={searchValue ?? ''}
              onChange={(e) => onSearchChange(e.target.value)}
              placeholder={searchPlaceholder}
              aria-label={searchAriaLabel}
              disabled={disabled}
              className="h-8 pl-8 pr-7 text-xs"
            />
            {searchValue ? (
              <button
                type="button"
                aria-label="Clear search"
                onClick={() => onSearchChange('')}
                className="absolute right-2 top-1/2 -translate-y-1/2 text-muted-foreground hover:text-foreground"
              >
                <X aria-hidden="true" className="h-3.5 w-3.5" />
              </button>
            ) : null}
          </div>
        ) : null}

        {filterSlot}

        {hasActiveFilters && onClearFilters ? (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            onClick={onClearFilters}
            className="h-8 px-2 text-xs text-muted-foreground hover:text-foreground"
          >
            Reset
            <X aria-hidden="true" className="ml-1 h-3.5 w-3.5" />
          </Button>
        ) : null}
      </div>

      {rightSlot ? <div className="flex items-center gap-2">{rightSlot}</div> : null}
    </div>
  );
}
