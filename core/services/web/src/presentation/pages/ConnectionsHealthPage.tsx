import {
  ConfirmActionDialog,
  PageHeader,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import { Cable, LayoutGrid } from 'lucide-react';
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
import type { CockpitNavigateFn } from '../shared';
import { ActiveConnectionsPanel } from './connections/ActiveConnectionsPanel';
import { CatalogConnectionsPanel } from './connections/CatalogConnectionsPanel';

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
  const [activeSearch, setActiveSearch] = useState('');
  const [catalogSearch, setCatalogSearch] = useState('');
  const [categoryFilter, setCategoryFilter] = useState<'ALL' | ConnectionCategoryValue>('ALL');
  const [connectionToDelete, setConnectionToDelete] = useState<ConnectionSpec | null>(null);
  const [deleteErrorMessage, setDeleteErrorMessage] = useState<string | null>(null);

  useEffect(() => {
    setActiveTab(initialTab);
  }, [initialTab]);

  const handleTabChange = (nextTab: 'catalog' | 'active'): void => {
    setActiveTab(nextTab);
    onNavigate?.({ to: '/connections', tab: nextTab });
  };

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
          <CatalogConnectionsPanel
            catalogItems={filteredCatalog}
            connectedCountsByVendor={connectedCountsByVendor}
            categoryOrder={CATEGORY_ORDER}
            categoryLabels={CATEGORY_LABELS}
            catalogSearch={catalogSearch}
            onCatalogSearchChange={setCatalogSearch}
            categoryFilter={categoryFilter}
            onCategoryFilterChange={setCategoryFilter}
            isLoading={catalogQuery.isLoading}
            problem={catalogQuery.problem ?? connectionsQuery.problem}
            onRetry={() => {
              void catalogQuery.refetch();
              void connectionsQuery.refetch();
            }}
            canOperate={canOperate}
            onNavigate={onNavigate}
          />
        </TabsContent>

        <TabsContent value="active" className="m-0 space-y-5 outline-none">
          <ActiveConnectionsPanel
            connections={filteredActiveConnections}
            categoryLabels={CATEGORY_LABELS}
            activeSearch={activeSearch}
            onActiveSearchChange={setActiveSearch}
            isLoading={connectionsQuery.isLoading}
            problem={connectionsQuery.problem}
            onRetry={() => void connectionsQuery.refetch()}
            canAdmin={canAdmin}
            onBrowseCatalog={() => handleTabChange('catalog')}
            onRequestDelete={(conn) => {
              setDeleteErrorMessage(null);
              setConnectionToDelete(conn);
            }}
            onNavigate={onNavigate}
          />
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
