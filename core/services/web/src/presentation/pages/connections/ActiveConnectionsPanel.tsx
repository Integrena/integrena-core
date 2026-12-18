import { Button, Input, Skeleton, StatusBadge, StatusTone } from '@integrena/ui';
import type { ApiProblem } from '@integrena/ui/network';
import { ArrowUpRight, Search, Trash2 } from 'lucide-react';
import React from 'react';
import type { ActiveConnectionCard, ConnectionCategoryValue, ConnectionSpec } from '../../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  ConnectorIcon,
  resolveConnectionStatusBadge,
} from '../../shared';

export interface ActiveConnectionsPanelProps {
  readonly connections: readonly ActiveConnectionCard[];
  readonly categoryLabels: Readonly<Record<ConnectionCategoryValue, string>>;
  readonly activeSearch: string;
  readonly onActiveSearchChange: (next: string) => void;
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onRetry: () => void;
  readonly canAdmin: boolean;
  readonly onBrowseCatalog: () => void;
  readonly onRequestDelete: (conn: ConnectionSpec) => void;
  readonly onNavigate?: CockpitNavigateFn;
}

export function ActiveConnectionsPanel({
  connections,
  categoryLabels,
  activeSearch,
  onActiveSearchChange,
  isLoading,
  problem,
  onRetry,
  canAdmin,
  onBrowseCatalog,
  onRequestDelete,
  onNavigate,
}: ActiveConnectionsPanelProps): React.JSX.Element {
  return (
    <>
      <ApiProblemBanner problem={problem} onRetry={onRetry} />

      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div className="relative w-full max-w-md">
          <Search
            aria-hidden="true"
            className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
          />
          <Input
            aria-label="Search active connections"
            value={activeSearch}
            onChange={(e) => onActiveSearchChange(e.target.value)}
            placeholder="Search active connections by name, vendor, or status..."
            className="pl-9"
          />
        </div>
        <span className="text-xs tabular-nums text-muted-foreground">
          {connections.length} configured
        </span>
      </div>

      {isLoading ? (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
          {Array.from({ length: 3 }, (_, idx) => (
            <Skeleton key={idx} className="h-40 w-full rounded-lg" />
          ))}
        </div>
      ) : connections.length === 0 ? (
        <div className="flex min-h-56 flex-col items-center justify-center rounded-lg border border-dashed border-border bg-muted/15 p-8 text-center">
          <h3 className="text-sm font-semibold text-foreground">No Active Connections</h3>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={onBrowseCatalog}
            className="mt-4"
          >
            Browse Catalog
          </Button>
        </div>
      ) : (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
          {connections.map((card) => {
            const conn = card.connection;
            const { label: statusLabel, tone: statusTone } = resolveConnectionStatusBadge(
              conn.status,
              conn.lastTestStatus,
            );

            return (
              <article
                key={conn.id}
                className="relative flex flex-col justify-between rounded-lg border border-border bg-card p-5 text-left shadow-xs transition-all hover:border-primary/50 hover:shadow-md has-[.card-primary-action:focus-visible]:ring-2 has-[.card-primary-action:focus-visible]:ring-ring"
              >
                <header className="flex items-start justify-between gap-3">
                  <div className="flex min-w-0 items-start gap-3">
                    <ConnectorIcon connectorType={conn.vendor} label={conn.name} size="md" />
                    <div className="min-w-0">
                      <h3 className="line-clamp-2 text-sm font-semibold leading-snug text-foreground">
                        <button
                          type="button"
                          onClick={() =>
                            onNavigate?.({
                              to: '/connections/$connectionId',
                              connectionId: conn.id,
                            })
                          }
                          className="card-primary-action cursor-pointer text-left text-sm font-semibold leading-snug text-foreground after:absolute after:inset-0 focus-visible:outline-none"
                        >
                          {conn.name}
                        </button>
                      </h3>
                      <span className="mt-0.5 block truncate font-mono text-xs text-muted-foreground">
                        {categoryLabels[conn.category]} · {conn.vendor}
                      </span>
                    </div>
                  </div>
                  <StatusBadge label={statusLabel} tone={statusTone} />
                </header>

                <footer className="mt-5 flex items-center justify-between border-t border-border/60 pt-3">
                  <StatusBadge label={conn.authType} tone={StatusTone.NEUTRAL} />

                  <div className="relative z-10 flex items-center gap-1.5">
                    <Button
                      type="button"
                      variant="outline"
                      size="sm"
                      onClick={() =>
                        onNavigate?.({
                          to: '/connections/$connectionId',
                          connectionId: conn.id,
                          tab: 'entities',
                        })
                      }
                      className="h-8 gap-1.5 text-xs font-medium"
                    >
                      <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>Manage Entities</span>
                    </Button>
                    {canAdmin ? (
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        aria-label={`Delete ${conn.name}`}
                        onClick={() => onRequestDelete(conn)}
                        className="h-8 w-8 p-0 text-muted-foreground hover:bg-destructive/10 hover:text-destructive"
                      >
                        <Trash2 aria-hidden="true" className="h-4 w-4" />
                      </Button>
                    ) : null}
                  </div>
                </footer>
              </article>
            );
          })}
        </div>
      )}
    </>
  );
}
