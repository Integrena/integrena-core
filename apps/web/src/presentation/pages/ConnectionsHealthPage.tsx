import {
  Button,
  Card,
  ConfirmActionDialog,
  Input,
  PageHeader,
  Skeleton,
  StatusBadge,
  StatusTone,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import { ArrowUpRight, Cable, LayoutGrid, Plus, Search, Trash2 } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import {
  useConnections,
  useConnectorCatalog,
  useDeleteConnection,
  useOperatorSession,
} from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  ConnectionCategory,
  type ConnectionCategoryValue,
  type ConnectionSpec,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  ConnectorIcon,
  resolveConnectionStatusBadge,
} from '../shared';

export interface ConnectionsHealthPageProps {
  readonly initialTab?: 'catalog' | 'active';
  readonly onNavigate?: CockpitNavigateFn;
}

const CATEGORY_ORDER: readonly ConnectionCategoryValue[] = [
  ConnectionCategory.HES,
  ConnectionCategory.MDM,
  ConnectionCategory.ERP,
  ConnectionCategory.OMS,
  ConnectionCategory.GIS,
  ConnectionCategory.EAM,
  ConnectionCategory.MESSAGING,
  ConnectionCategory.GATEWAY,
  ConnectionCategory.GENERIC,
];

const CATEGORY_LABELS: Record<ConnectionCategoryValue, string> = {
  HES: 'HES',
  MDM: 'MDM',
  ERP: 'ERP',
  OMS: 'OMS',
  GIS: 'GIS',
  EAM: 'EAM',
  MESSAGING: 'Messaging',
  GATEWAY: 'Gateways',
  GENERIC: 'API & REST',
};

export function ConnectionsHealthPage({
  initialTab = 'catalog',
  onNavigate,
}: ConnectionsHealthPageProps = {}): React.JSX.Element {
  const [activeTab, setActiveTab] = useState<'catalog' | 'active'>(initialTab);

  useEffect(() => {
    setActiveTab(initialTab);
  }, [initialTab]);

  const handleTabChange = (nextTab: 'catalog' | 'active'): void => {
    setActiveTab(nextTab);
    onNavigate?.({ to: '/connections', tab: nextTab });
  };
  const [activeSearch, setActiveSearch] = useState('');
  const [catalogSearch, setCatalogSearch] = useState('');
  const [categoryFilter, setCategoryFilter] = useState<'ALL' | ConnectionCategoryValue>('ALL');
  const [connectionToDelete, setConnectionToDelete] = useState<ConnectionSpec | null>(null);
  const [deleteErrorMessage, setDeleteErrorMessage] = useState<string | null>(null);

  const connectionsQuery = useConnections();
  const catalogQuery = useConnectorCatalog();
  const deleteMutation = useDeleteConnection();
  const session = useOperatorSession();
  const canOperate = canOperateCockpit(session.capabilities);
  const canAdmin = canExecuteReplay(session.capabilities);

  const activeConnections = connectionsQuery.data ?? [];
  const catalogItems = catalogQuery.data ?? [];

  const connectedCountsByVendor = useMemo(() => {
    const counts = new Map<string, number>();
    for (const card of activeConnections) {
      const vendor = card.connection.vendor.toLowerCase();
      counts.set(vendor, (counts.get(vendor) ?? 0) + 1);
    }
    return counts;
  }, [activeConnections]);

  const filteredActiveConnections = useMemo(() => {
    const q = activeSearch.trim().toLowerCase();
    if (!q) return activeConnections;
    return activeConnections.filter((card) => {
      const c = card.connection;
      return (
        c.name.toLowerCase().includes(q) ||
        c.vendor.toLowerCase().includes(q) ||
        c.category.toLowerCase().includes(q) ||
        c.status.toLowerCase().includes(q)
      );
    });
  }, [activeConnections, activeSearch]);

  const filteredCatalog = useMemo(() => {
    const q = catalogSearch.trim().toLowerCase();
    return catalogItems.filter((item) => {
      if (categoryFilter !== 'ALL' && item.category !== categoryFilter) {
        return false;
      }
      if (!q) return true;
      return (
        item.name.toLowerCase().includes(q) ||
        item.vendor.toLowerCase().includes(q) ||
        item.category.toLowerCase().includes(q) ||
        item.protocol.toLowerCase().includes(q)
      );
    });
  }, [catalogItems, categoryFilter, catalogSearch]);

  const handleConfirmDelete = async (): Promise<void> => {
    if (!connectionToDelete) return;
    setDeleteErrorMessage(null);
    const res = await deleteMutation.mutateAsync(connectionToDelete.id);
    if (res.ok) {
      setConnectionToDelete(null);
    } else {
      setDeleteErrorMessage(res.error.message || 'Failed to delete connection.');
    }
  };

  return (
    <div className="space-y-6">
      <PageHeader title="Connections" />

      <Tabs
        value={activeTab}
        onValueChange={(value) => handleTabChange(value === 'active' ? 'active' : 'catalog')}
        className="space-y-6"
      >
        <TabsList variant="underline">
          <TabsTrigger value="catalog" variant="underline" className="gap-1.5">
            <LayoutGrid aria-hidden="true" className="h-4 w-4" />
            <span>Catalog ({filteredCatalog.length})</span>
          </TabsTrigger>
          <TabsTrigger value="active" variant="underline" className="gap-1.5">
            <Cable aria-hidden="true" className="h-4 w-4" />
            <span>Active Connections ({activeConnections.length})</span>
          </TabsTrigger>
        </TabsList>

        <TabsContent value="catalog" className="m-0 space-y-5 outline-none">
          <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
            <div className="relative w-full max-w-md">
              <Search
                aria-hidden="true"
                className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
              />
              <Input
                aria-label="Search catalog connectors"
                value={catalogSearch}
                onChange={(e) => setCatalogSearch(e.target.value)}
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
                onClick={() => setCategoryFilter('ALL')}
                className="h-8 rounded-md text-xs"
              >
                All
              </Button>
              {CATEGORY_ORDER.map((category) => {
                const isSelected = categoryFilter === category;
                return (
                  <Button
                    key={category}
                    type="button"
                    size="sm"
                    variant={isSelected ? 'default' : 'outline'}
                    aria-pressed={isSelected}
                    onClick={() => setCategoryFilter(category)}
                    className="h-8 rounded-md text-xs"
                  >
                    {CATEGORY_LABELS[category]}
                  </Button>
                );
              })}
            </div>
          </div>

          <ApiProblemBanner
            problem={catalogQuery.problem ?? connectionsQuery.problem}
            onRetry={() => {
              void catalogQuery.refetch();
              void connectionsQuery.refetch();
            }}
          />

          {catalogQuery.isLoading ? (
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
              {Array.from({ length: 6 }, (_, idx) => (
                <Skeleton key={idx} className="h-44 w-full rounded-lg" />
              ))}
            </div>
          ) : filteredCatalog.length === 0 ? (
            <div className="flex min-h-[220px] flex-col items-center justify-center rounded-lg border border-dashed border-border bg-muted/15 p-8 text-center">
              <h3 className="text-sm font-semibold text-foreground">No Connectors Found</h3>
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => {
                  setCatalogSearch('');
                  setCategoryFilter('ALL');
                }}
                className="mt-4"
              >
                Clear Filters
              </Button>
            </div>
          ) : (
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
              {filteredCatalog.map((item) => {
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
                              {CATEGORY_LABELS[item.category]} · {item.vendor}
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
                          onClick={() =>
                            onNavigate?.({ to: '/connections/new', vendor: item.vendor })
                          }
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
        </TabsContent>

        <TabsContent value="active" className="m-0 space-y-5 outline-none">
          <ApiProblemBanner
            problem={connectionsQuery.problem}
            onRetry={() => void connectionsQuery.refetch()}
          />

          <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
            <div className="relative w-full max-w-md">
              <Search
                aria-hidden="true"
                className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
              />
              <Input
                aria-label="Search active connections"
                value={activeSearch}
                onChange={(e) => setActiveSearch(e.target.value)}
                placeholder="Search active connections by name, vendor, or status..."
                className="pl-9"
              />
            </div>
            <span className="text-xs tabular-nums text-muted-foreground">
              {filteredActiveConnections.length} configured
            </span>
          </div>

          {connectionsQuery.isLoading ? (
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
              {Array.from({ length: 3 }, (_, idx) => (
                <Skeleton key={idx} className="h-40 w-full rounded-lg" />
              ))}
            </div>
          ) : filteredActiveConnections.length === 0 ? (
            <div className="flex min-h-[220px] flex-col items-center justify-center rounded-lg border border-dashed border-border bg-muted/15 p-8 text-center">
              <h3 className="text-sm font-semibold text-foreground">No Active Connections</h3>
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => handleTabChange('catalog')}
                className="mt-4"
              >
                Browse Catalog
              </Button>
            </div>
          ) : (
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
              {filteredActiveConnections.map((card) => {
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
                            {CATEGORY_LABELS[conn.category]} · {conn.vendor}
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
                            onClick={() => {
                              setDeleteErrorMessage(null);
                              setConnectionToDelete(conn);
                            }}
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
        </TabsContent>
      </Tabs>

      <ConfirmActionDialog
        open={connectionToDelete !== null}
        onOpenChange={(open) => {
          if (!open) {
            setDeleteErrorMessage(null);
            setConnectionToDelete(null);
          }
        }}
        title="Delete Connection"
        description={
          <>
            Are you sure you want to delete{' '}
            <span className="font-semibold text-foreground">{connectionToDelete?.name}</span>?
            Historical entities and synced data remain preserved.
          </>
        }
        confirmLabel="Delete Connection"
        pendingLabel="Deleting..."
        isPending={deleteMutation.isPending}
        errorMessage={deleteErrorMessage}
        onConfirm={() => void handleConfirmDelete()}
      />
    </div>
  );
}
