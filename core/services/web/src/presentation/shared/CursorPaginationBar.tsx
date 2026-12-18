import { Button } from '@integrena/ui';
import React from 'react';

export interface CursorPaginationBarProps {
  readonly itemCount: number;
  readonly pageNumber: number;
  readonly itemNoun: string;
  readonly hasPrevious: boolean;
  readonly hasNext: boolean;
  readonly isFetching: boolean;
  readonly onPrevious: () => void;
  readonly onNext: () => void;
}

export function CursorPaginationBar({
  itemCount,
  pageNumber,
  itemNoun,
  hasPrevious,
  hasNext,
  isFetching,
  onPrevious,
  onNext,
}: CursorPaginationBarProps): React.JSX.Element {
  return (
    <div className="flex items-center justify-between text-xs text-muted-foreground">
      <span>
        Showing {itemCount} {itemNoun} on page {pageNumber}
      </span>
      <div className="flex items-center gap-2">
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={!hasPrevious || isFetching}
          onClick={onPrevious}
        >
          Previous
        </Button>
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={!hasNext || isFetching}
          onClick={onNext}
        >
          Next
        </Button>
      </div>
    </div>
  );
}
