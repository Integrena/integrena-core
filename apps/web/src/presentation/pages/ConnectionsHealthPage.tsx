import {
  Badge,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  formatUtcTimestamp,
  PageHeader,
  Skeleton,
  StatusBadge,
  StatusTone,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import {
  ArrowRight,
  Cable,
  CheckCircle2,
  Database,
  Plus,
  RefreshCw,
  ShieldCheck,
  Sparkles,
} from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useConnections,
  useConnectorCatalog,
  useOperatorSession,
  useTestConnection,
} from '../../application';
import {
  canOperateCockpit,
  CertExpiryStatus,
  ConnectionCategory,
  type ConnectionCategoryValue,
  ConnectionTestStatus,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  mapCircuitBreakerTone,
  mapOpsStatusTone,
} from '../shared';

export interface ConnectionsHealthPageProps {
  readonly onNavigate?: CockpitNavigateFn;
}

const CATEGORY_ORDER: readonly ConnectionCategoryValue[] = [
  ConnectionCategory.HES,
  ConnectionCategory.MDM,
  ConnectionCategory.ERP,
  ConnectionCategory.OMS,
  ConnectionCategory.GENERIC,
];

const CATEGORY_LABELS: Record<ConnectionCategoryValue, string> = {
  HES: 'Head-End Systems (HES)',
  MDM: 'Meter Data Management (MDM)',
  ERP: 'Enterprise ERP & CIS',
  OMS: 'Outage Management (OMS)',
  GENERIC: 'Generic REST & Webhook',
};

export function ConnectionsHealthPage({
  onNavigate,
}: ConnectionsHealthPageProps = {}): React.JSX.Element {
  const [activeTab, setActiveTab] = useState<'active' | 'directory'>('active');
  const [categoryFilter, setCategoryFilter] = useState<'ALL' | ConnectionCategoryValue>('ALL');
  const connectionsQuery = useConnections();
  const catalogQuery = useConnectorCatalog();
  const testMutation = useTestConnection();
  const session = useOperatorSession();
  const canOperate = canOperateCockpit(session.capabilities);

  const activeConnections = connectionsQuery.data ?? [];
  const catalogItems = catalogQuery.data ?? [];

  const filteredCatalog = useMemo(() => {
    if (categoryFilter === 'ALL') {
      return catalogItems;
    }
    return catalogItems.filter((item) => item.category === categoryFilter);
  }, [catalogItems, categoryFilter]);

  const testProblem = testMutation.data && !testMutation.data.ok ? testMutation.data.error : null;
  const primaryProblem = connectionsQuery.problem ?? catalogQuery.problem ?? testProblem;
  const isFetchingAny = connectionsQuery.isFetching || catalogQuery.isFetching;

  const handleRefreshAll = (): void => {
    void connectionsQuery.refetch();
    void catalogQuery.refetch();
  };

  return (
    <div className="space-y-6">
      <PageHeader
        title="Connections & Master Data Sync"
        description="Connect utility HES, MDM, SAP IS-U, and OMS endpoints, discover syncable entities, schedule Temporal syncs, and monitor mTLS certificate health."
        actions={
          <div className="flex flex-wrap items-center gap-2">
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isFetchingAny}
              onClick={handleRefreshAll}
              className="gap-1.5"
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${isFetchingAny ? 'animate-spin' : ''}`}
              />
              <span>Refresh</span>
            </Button>
            {canOperate ? (
              <Button
                type="button"
                size="sm"
                onClick={() => onNavigate?.({ to: '/connections/new' })}
                className="gap-1.5"
              >
                <Plus aria-hidden="true" className="h-3.5 w-3.5" />
                <span>New Connection</span>
              </Button>
            ) : null}
          </div>
        }
      />

      <ApiProblemBanner
        problem={primaryProblem}
        onRetry={handleRefreshAll}
        titlePrefix="Connection Health Probe Failed"
      />

      <Tabs
        value={activeTab}
        onValueChange={(value) => setActiveTab(value === 'directory' ? 'directory' : 'active')}
      >
        <TabsList>
          <TabsTrigger value="active">
            Active Connections ({activeConnections.length})
          </TabsTrigger>
          <TabsTrigger value="directory">
            Connector Directory ({catalogItems.length})
          </TabsTrigger>
        </TabsList>

        <TabsContent value="active" className="mt-4 space-y-6">
          <div className="space-y-3">
            <div className="flex items-center justify-between">
              <h2 className="text-sm font-semibold tracking-tight text-foreground">
                Configured Utility Connections
              </h2>
              <span className="text-xs text-muted-foreground">
                Click Manage to discover entities, configure schedules/webhooks, or run Sync Now.
              </span>
            </div>

            {connectionsQuery.isLoading ? (
              <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
                {Array.from({ length: 2 }, (_, idx) => (
                  <Skeleton key={idx} className="h-44 rounded-xl" />
                ))}
              </div>
            ) : activeConnections.length === 0 ? (
              <Card>
                <CardContent className="flex flex-col items-center gap-3 py-10 text-center">
                  <Database aria-hidden="true" className="h-6 w-6 text-muted-foreground" />
                  <p className="text-sm font-medium text-foreground">
                    No self-service connections configured yet
                  </p>
                  <p className="max-w-md text-xs text-muted-foreground">
                    Browse the Connector Directory tab to connect SAP IS-U, Oracle MDM, Landis+Gyr,
                    Itron, or any REST/Webhook utility endpoint.
                  </p>
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    onClick={() => setActiveTab('directory')}
                  >
                    Browse Connector Directory
                  </Button>
                </CardContent>
              </Card>
            ) : (
              <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
                {activeConnections.map((card) => {
                  const conn = card.connection;
                  const testTone =
                    conn.lastTestStatus === ConnectionTestStatus.HEALTHY
                      ? StatusTone.HEALTHY
                      : conn.lastTestStatus === ConnectionTestStatus.UNREACHABLE ||
                          conn.lastTestStatus === ConnectionTestStatus.CERT_ERROR
                        ? StatusTone.CRITICAL
                        : StatusTone.NEUTRAL;
                  return (
                    <Card key={conn.id} className="flex flex-col justify-between">
                      <CardHeader className="flex flex-row flex-wrap items-start justify-between gap-2 pb-3">
                        <div className="space-y-1">
                          <CardTitle className="flex items-center gap-2 text-base">
                            <Cable aria-hidden="true" className="h-4 w-4 text-primary" />
                            <span>{conn.name}</span>
                          </CardTitle>
                          <div className="flex flex-wrap items-center gap-1.5 font-mono text-xs text-muted-foreground">
                            <Badge variant="outline">{conn.category}</Badge>
                            <span>{conn.vendor}</span>
                            <span>·</span>
                            <span>{conn.protocol}</span>
                            <span>·</span>
                            <span>{conn.authType}</span>
                          </div>
                        </div>
                        <div className="flex flex-wrap items-center gap-1.5">
                          <StatusBadge
                            label={conn.lastTestStatus ?? conn.status}
                            tone={testTone}
                          />
                        </div>
                      </CardHeader>
                      <CardContent className="space-y-3 text-xs">
                        <div className="rounded-md border border-border bg-muted/40 px-3 py-2 font-mono text-[11px] break-all text-foreground">
                          {conn.endpointUrl}
                        </div>

                        {card.health ? (
                          <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-border bg-card p-2.5">
                            <div className="flex items-center gap-2">
                              <ShieldCheck
                                aria-hidden="true"
                                className="h-4 w-4 text-muted-foreground"
                              />
                              <div>
                                <div className="font-medium text-foreground">
                                  mTLS & Circuit Health
                                </div>
                                <div className="font-mono text-[11px] text-muted-foreground">
                                  {card.health.certSubject ??
                                    (conn.mtlsCertPath
                                      ? conn.mtlsCertPath
                                      : 'No client certificate configured')}
                                </div>
                              </div>
                            </div>
                            <div className="flex flex-wrap items-center justify-end gap-1.5">
                              <StatusBadge
                                label={`CB: ${card.health.circuitState}`}
                                tone={mapCircuitBreakerTone(card.health.circuitState)}
                              />
                              <StatusBadge
                                label={
                                  card.health.certStatus === CertExpiryStatus.NOT_CONFIGURED
                                    ? 'NO CERT'
                                    : card.health.certDaysRemaining !== null
                                      ? `${card.health.certStatus} (${card.health.certDaysRemaining}d)`
                                      : card.health.certStatus
                                }
                                tone={mapOpsStatusTone(card.health.certStatus)}
                              />
                            </div>
                          </div>
                        ) : null}

                        <div className="grid grid-cols-3 gap-2 rounded-md border border-border bg-card p-2.5 text-center">
                          <div>
                            <div className="text-[11px] text-muted-foreground">Entities</div>
                            <div className="font-mono text-sm font-semibold text-foreground">
                              {card.enabledEntityCount}/{card.entityCount}
                            </div>
                          </div>
                          <div>
                            <div className="text-[11px] text-muted-foreground">Records Synced</div>
                            <div className="font-mono text-sm font-semibold text-foreground">
                              {card.totalRecordsSynced.toLocaleString()}
                            </div>
                          </div>
                          <div>
                            <div className="text-[11px] text-muted-foreground">Last Sync</div>
                            <div className="truncate font-mono text-[11px] text-foreground">
                              {card.lastSyncedAtUtc
                                ? formatUtcTimestamp(card.lastSyncedAtUtc)
                                : 'Never'}
                            </div>
                          </div>
                        </div>

                        <div className="flex flex-wrap items-center justify-end gap-2 pt-1">
                          {canOperate ? (
                            <Button
                              type="button"
                              variant="outline"
                              size="sm"
                              disabled={testMutation.isPending}
                              onClick={() => testMutation.mutate(conn.id)}
                              className="gap-1.5"
                            >
                              <CheckCircle2 aria-hidden="true" className="h-3.5 w-3.5" />
                              <span>Test</span>
                            </Button>
                          ) : null}
                          <Button
                            type="button"
                            size="sm"
                            onClick={() =>
                              onNavigate?.({
                                to: '/connections/$connectionId',
                                connectionId: conn.id,
                              })
                            }
                            className="gap-1.5"
                          >
                            <span>Manage</span>
                            <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
                          </Button>
                        </div>
                      </CardContent>
                    </Card>
                  );
                })}
              </div>
            )}
          </div>
        </TabsContent>

        <TabsContent value="directory" className="mt-4 space-y-4">
          <div className="flex flex-wrap items-center gap-2">
            <Button
              type="button"
              size="sm"
              variant={categoryFilter === 'ALL' ? 'default' : 'outline'}
              onClick={() => setCategoryFilter('ALL')}
            >
              All ({catalogItems.length})
            </Button>
            {CATEGORY_ORDER.map((category) => (
              <Button
                key={category}
                type="button"
                size="sm"
                variant={categoryFilter === category ? 'default' : 'outline'}
                onClick={() => setCategoryFilter(category)}
              >
                {CATEGORY_LABELS[category]}
              </Button>
            ))}
          </div>

          {catalogQuery.isLoading ? (
            <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
              {Array.from({ length: 6 }, (_, idx) => (
                <Skeleton key={idx} className="h-48 rounded-xl" />
              ))}
            </div>
          ) : (
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
              {filteredCatalog.map((item) => (
                <Card key={item.vendor} className="flex flex-col justify-between">
                  <CardHeader className="pb-2">
                    <div className="flex items-start justify-between gap-2">
                      <CardTitle className="text-base">{item.name}</CardTitle>
                      <Badge variant="secondary">{item.category}</Badge>
                    </div>
                    <div className="flex flex-wrap items-center gap-1.5 font-mono text-[11px] text-muted-foreground">
                      <span>{item.protocol}</span>
                      <span>·</span>
                      <span>{item.defaultAuthType}</span>
                    </div>
                  </CardHeader>
                  <CardContent className="flex flex-1 flex-col justify-between space-y-4 text-xs">
                    <p className="text-muted-foreground">{item.description}</p>
                    <div className="space-y-3">
                      <div className="flex flex-wrap items-center gap-1.5">
                        {item.supportsDiscovery ? (
                          <Badge variant="outline" className="gap-1">
                            <Sparkles aria-hidden="true" className="h-3 w-3" />
                            <span>Auto-Discovery</span>
                          </Badge>
                        ) : null}
                        {item.supportsWebhooks ? (
                          <Badge variant="outline">Webhooks</Badge>
                        ) : null}
                      </div>
                      <Button
                        type="button"
                        size="sm"
                        className="w-full gap-1.5"
                        disabled={!canOperate}
                        onClick={() =>
                          onNavigate?.({ to: '/connections/new', vendor: item.vendor })
                        }
                      >
                        <Plus aria-hidden="true" className="h-3.5 w-3.5" />
                        <span>Connect</span>
                      </Button>
                    </div>
                  </CardContent>
                </Card>
              ))}
            </div>
          )}
        </TabsContent>
      </Tabs>
    </div>
  );
}
