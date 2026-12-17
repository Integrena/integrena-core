import { Button } from '@integrena/ui';
import React from 'react';

export interface OffsetPaginationBarProps {
  readonly offset: number;
  readonly pageSize: number;
  readonly itemCount: number;
  readonly totalCount: number;
  readonly isFetching: boolean;
  readonly onPrevious: () => void;
  readonly onNext: () => void;
}

export function OffsetPaginationBar({
  offset,
  pageSize,
  itemCount,
  totalCount,
  isFetching,
  onPrevious,
  onNext,
}: OffsetPaginationBarProps): React.JSX.Element {
  const rangeStart = totalCount === 0 ? 0 : offset + 1;
  const rangeEnd = Math.min(offset + itemCount, totalCount);

  return (
    <div className="flex items-center justify-between text-xs text-muted-foreground">
      <span>
        Showing {rangeStart}–{rangeEnd} of {totalCount}
      </span>
      <div className="flex items-center gap-2">
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={offset === 0 || isFetching}
          onClick={onPrevious}
        >
          Previous
        </Button>
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={offset + pageSize >= totalCount || isFetching}
          onClick={onNext}
        >
          Next
        </Button>
      </div>
    </div>
  );
}
