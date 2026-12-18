import { ChevronLeft, ChevronRight } from 'lucide-react';
import { Button } from './button';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from './select';

export const DEFAULT_PAGE_SIZE_OPTIONS = [20, 50, 100] as const;

export interface PaginationBounds {
  readonly startIndex: number;
  readonly endIndex: number;
  readonly pageCount: number;
  readonly clampedPageIndex: number;
}

export function computePaginationBounds(
  totalItems: number,
  pageIndex: number,
  pageSize: number,
): PaginationBounds {
  const safeSize = Math.max(1, pageSize);
  const pageCount = Math.max(1, Math.ceil(totalItems / safeSize));
  const clampedPageIndex = Math.min(Math.max(0, pageIndex), pageCount - 1);
  if (totalItems <= 0) {
    return { startIndex: 0, endIndex: 0, pageCount: 1, clampedPageIndex: 0 };
  }
  const startIndex = clampedPageIndex * safeSize + 1;
  const endIndex = Math.min(totalItems, (clampedPageIndex + 1) * safeSize);
  return { startIndex, endIndex, pageCount, clampedPageIndex };
}

export interface DataTablePaginationProps {
  readonly totalItems: number;
  readonly pageIndex: number;
  readonly pageSize: number;
  readonly onPageIndexChange: (nextPageIndex: number) => void;
  readonly onPageSizeChange?: (nextPageSize: number) => void;
  readonly pageSizeOptions?: readonly number[];
}

export function DataTablePagination({
  totalItems,
  pageIndex,
  pageSize,
  onPageIndexChange,
  onPageSizeChange,
  pageSizeOptions = DEFAULT_PAGE_SIZE_OPTIONS,
}: DataTablePaginationProps) {
  const { startIndex, endIndex, pageCount, clampedPageIndex } = computePaginationBounds(
    totalItems,
    pageIndex,
    pageSize,
  );
  const canPrevious = clampedPageIndex > 0;
  const canNext = clampedPageIndex + 1 < pageCount;

  return (
    <div className="flex flex-wrap items-center justify-between gap-3 border-t border-input bg-muted/30 px-4 py-2 text-xs text-muted-foreground">
      <span className="font-mono tabular-nums">
        Showing {startIndex}–{endIndex} of {totalItems}
      </span>

      <div className="flex items-center gap-3">
        {onPageSizeChange ? (
          <div className="flex items-center gap-1.5">
            <span>Rows</span>
            <Select
              value={String(pageSize)}
              onValueChange={(val) => {
                const parsed = Number(val);
                if (Number.isFinite(parsed) && parsed > 0) {
                  onPageSizeChange(parsed);
                }
              }}
            >
              <SelectTrigger aria-label="Rows per page" className="h-7 w-16 px-2 font-mono text-xs">
                <SelectValue />
              </SelectTrigger>
              <SelectContent align="end">
                {pageSizeOptions.map((size) => (
                  <SelectItem key={size} value={String(size)} className="font-mono text-xs">
                    {size}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        ) : null}

        <span className="font-mono tabular-nums">
          Page {clampedPageIndex + 1} of {pageCount}
        </span>

        <div className="flex items-center gap-1">
          <Button
            type="button"
            variant="outline"
            size="icon"
            aria-label="Previous page"
            className="h-7 w-7"
            disabled={!canPrevious}
            onClick={() => onPageIndexChange(clampedPageIndex - 1)}
          >
            <ChevronLeft aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
          <Button
            type="button"
            variant="outline"
            size="icon"
            aria-label="Next page"
            className="h-7 w-7"
            disabled={!canNext}
            onClick={() => onPageIndexChange(clampedPageIndex + 1)}
          >
            <ChevronRight aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        </div>
      </div>
    </div>
  );
}
