import { Button, Card, Input, Skeleton, StatusBadge, StatusTone } from '@integrena/ui';
import type { ApiProblem } from '@integrena/ui/network';
import { Plus, Search } from 'lucide-react';
import React from 'react';
import {
  type ConnectionCategoryValue,
  type ConnectorCatalogItem,
} from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, ConnectorIcon } from '../../shared';

export interface CatalogConnectionsPanelProps {
  readonly catalogItems: readonly ConnectorCatalogItem[];
  readonly connectedCountsByVendor: ReadonlyMap<string, number>;
  readonly categoryOrder: readonly ConnectionCategoryValue[];
  readonly categoryLabels: Readonly<Record<ConnectionCategoryValue, string>>;
  readonly catalogSearch: string;
  readonly onCatalogSearchChange: (next: string) => void;
  readonly categoryFilter: 'ALL' | ConnectionCategoryValue;
  readonly onCategoryFilterChange: (next: 'ALL' | ConnectionCategoryValue) => void;
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onRetry: () => void;
  readonly canOperate: boolean;
  readonly onNavigate?: CockpitNavigateFn;
}

export function CatalogConnectionsPanel({
  catalogItems,
  connectedCountsByVendor,
  categoryOrder,
  categoryLabels,
  catalogSearch,
  onCatalogSearchChange,
  categoryFilter,
  onCategoryFilterChange,
  isLoading,
  problem,
  onRetry,
  canOperate,
  onNavigate,
}: CatalogConnectionsPanelProps): React.JSX.Element {
  return (
    <>
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div className="relative w-full max-w-md">
          <Search
            aria-hidden="true"
            className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
          />
          <Input
            aria-label="Search catalog connectors"
            value={catalogSearch}
            onChange={(e) => onCatalogSearchChange(e.target.value)}
            placeholder="Search connectors by name, category, or protocol..."
            className="pl-9"
          />
        </div>

        <div className="flex flex-wrap gap-1.5">
          <Button
            type="button"
            size="sm"
            variant={categoryFilter === 'ALL' ? 'default' : 'outline'}
            aria-pressed={categoryFilter === 'ALL'}
            onClick={() => onCategoryFilterChange('ALL')}
            className="h-8 rounded-md text-xs"
          >
            All
          </Button>
          {categoryOrder.map((category) => {
            const isSelected = categoryFilter === category;
            return (
              <Button
                key={category}
                type="button"
                size="sm"
                variant={isSelected ? 'default' : 'outline'}
                aria-pressed={isSelected}
                onClick={() => onCategoryFilterChange(category)}
                className="h-8 rounded-md text-xs"
              >
                {categoryLabels[category]}
              </Button>
            );
          })}
        </div>
      </div>

      <ApiProblemBanner problem={problem} onRetry={onRetry} />

      {isLoading ? (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
          {Array.from({ length: 6 }, (_, idx) => (
            <Skeleton key={idx} className="h-44 w-full rounded-lg" />
          ))}
        </div>
      ) : catalogItems.length === 0 ? (
        <div className="flex min-h-56 flex-col items-center justify-center rounded-lg border border-dashed border-border bg-muted/15 p-8 text-center">
          <h3 className="text-sm font-semibold text-foreground">No Connectors Found</h3>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => {
              onCatalogSearchChange('');
              onCategoryFilterChange('ALL');
            }}
            className="mt-4"
          >
            Clear Filters
          </Button>
        </div>
      ) : (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
          {catalogItems.map((item) => {
            const connectedCount = connectedCountsByVendor.get(item.vendor.toLowerCase()) ?? 0;
            const isConnected = connectedCount > 0;
            return (
              <Card
                key={item.vendor}
                className="flex flex-col justify-between p-5 transition-all hover:border-primary/50 hover:shadow-md"
              >
                <div>
                  <div className="flex items-start gap-3">
                    <ConnectorIcon connectorType={item.vendor} label={item.name} size="md" />
                    <div className="min-w-0 flex-1">
                      <h3 className="text-sm font-semibold leading-snug text-foreground">
                        {item.name}
                      </h3>
                      <div className="mt-1 flex flex-wrap items-center gap-2">
                        <span className="font-mono text-xs text-muted-foreground">
                          {categoryLabels[item.category]} · {item.vendor}
                        </span>
                        {isConnected ? (
                          <StatusBadge
                            label={`${connectedCount} Connected`}
                            tone={StatusTone.HEALTHY}
                          />
                        ) : null}
                      </div>
                    </div>
                  </div>
                </div>

                <div className="mt-5 flex items-center justify-between border-t border-border/60 pt-3">
                  <StatusBadge label={item.defaultAuthType} tone={StatusTone.NEUTRAL} />
                  {canOperate ? (
                    <Button
                      type="button"
                      size="sm"
                      variant={isConnected ? 'outline' : 'default'}
                      onClick={() => onNavigate?.({ to: '/connections/new', vendor: item.vendor })}
                      className="gap-1.5 font-medium"
                    >
                      <Plus aria-hidden="true" className="h-4 w-4" />
                      <span>{isConnected ? 'Add Another' : 'Connect'}</span>
                    </Button>
                  ) : null}
                </div>
              </Card>
            );
          })}
        </div>
      )}
    </>
  );
}
