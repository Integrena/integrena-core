import { Button, Card, CardContent, Input } from '@integrena/ui';
import { Search } from 'lucide-react';
import React, { useState } from 'react';
import type { CockpitNavigateFn } from '../../shared';

export interface HealthQuickSearchCardProps {
  readonly onNavigate: CockpitNavigateFn;
}

export function HealthQuickSearchCard({
  onNavigate,
}: HealthQuickSearchCardProps): React.JSX.Element {
  const [quickSearch, setQuickSearch] = useState('');

  const handleQuickSearch = (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const trimmed = quickSearch.trim();
    if (trimmed) {
      onNavigate({ to: '/lineage', q: trimmed });
    }
  };

  return (
    <Card>
      <CardContent className="p-3.5">
        <form
          onSubmit={handleQuickSearch}
          className="flex flex-col gap-2 sm:flex-row sm:items-center"
        >
          <div className="relative flex-1">
            <Search
              aria-hidden="true"
              className="pointer-events-none absolute top-1/2 left-3 h-4 w-4 -translate-y-1/2 text-muted-foreground"
            />
            <Input
              aria-label="Global lineage search"
              className="pl-9 font-mono text-xs"
              placeholder="Search by Meter Serial, Batch ID, Correlation ID, or External ACK..."
              value={quickSearch}
              onChange={(event) => setQuickSearch(event.target.value)}
            />
          </div>
          <Button
            type="submit"
            variant="secondary"
            size="sm"
            disabled={!quickSearch.trim()}
            className="h-9 shrink-0 px-4"
          >
            Trace Lineage
          </Button>
        </form>
      </CardContent>
    </Card>
  );
}
