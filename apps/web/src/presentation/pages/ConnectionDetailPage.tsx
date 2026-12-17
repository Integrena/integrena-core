import {
  Button,
  PageHeader,
  Skeleton,
  StatusBadge,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import { CheckCircle2, Loader2, Webhook } from 'lucide-react';
import React, { useEffect, useState } from 'react';
import { useConnectionDetail, useOperatorSession, useTestConnection } from '../../application';
import { canExecuteReplay, canOperateCockpit } from '../../domain';
import { ConnectionInboundRoutesTab } from '../components/connections/ConnectionInboundRoutesTab';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  type ConnectionDetailTab,
  ConnectorIcon,
  resolveConnectionStatusBadge,
} from '../shared';
import { ConnectionEntitiesTab } from './connections/ConnectionEntitiesTab';
import { ConnectionSettingsTab } from './connections/ConnectionSettingsTab';

export interface ConnectionDetailPageProps {
  readonly connectionId: string;
  readonly initialTab?: ConnectionDetailTab;
  readonly onNavigate: CockpitNavigateFn;
}

export function ConnectionDetailPage({
  connectionId,
  initialTab = 'connection',
  onNavigate,
}: ConnectionDetailPageProps): React.JSX.Element {
  const [activeTab, setActiveTab] = useState<ConnectionDetailTab>(initialTab);

  useEffect(() => {
    setActiveTab(initialTab);
  }, [initialTab]);

  const handleTabChange = (nextTab: ConnectionDetailTab): void => {
    setActiveTab(nextTab);
    onNavigate({ to: '/connections/$connectionId', connectionId, tab: nextTab });
  };

  const detailQuery = useConnectionDetail(connectionId);
  const testMutation = useTestConnection();
  const session = useOperatorSession();
  const canOperate = canOperateCockpit(session.capabilities);
  const canAdmin = canExecuteReplay(session.capabilities);

  if (detailQuery.isLoading) {
    return (
      <div className="space-y-4">
        <Skeleton className="h-12 rounded-lg" />
        <Skeleton className="h-64 rounded-lg" />
      </div>
    );
  }

  const detail = detailQuery.data;
  const conn = detail?.connection;
  const entities = detail?.entities ?? [];
  const recentRuns = detail?.recentRuns ?? [];
  const health = detail?.health ?? null;
  const connBadge = conn
    ? resolveConnectionStatusBadge(conn.status, conn.lastTestStatus)
    : null;
  const testProblem = testMutation.data && !testMutation.data.ok ? testMutation.data.error : null;

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex items-center gap-2.5">
            {conn ? (
              <ConnectorIcon connectorType={conn.vendor} label={conn.name} size="sm" />
            ) : null}
            <span>{conn ? conn.name : `Connection ${connectionId}`}</span>
            {connBadge ? <StatusBadge label={connBadge.label} tone={connBadge.tone} /> : null}
          </span>
        }
        backButton={{
          label: 'Back to Connections',
          onClick: () => onNavigate({ to: '/connections', tab: 'active' }),
        }}
        actions={
          conn && canOperate ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={testMutation.isPending}
              onClick={() => {
                testMutation.reset();
                testMutation.mutate(connectionId);
              }}
              className="gap-1.5"
            >
              {testMutation.isPending ? (
                <Loader2 aria-hidden="true" className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <CheckCircle2 aria-hidden="true" className="h-3.5 w-3.5" />
              )}
              <span>Test Connection</span>
            </Button>
          ) : undefined
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem ?? testProblem}
        onRetry={() => {
          if (detailQuery.problem) void detailQuery.refetch();
          else testMutation.reset();
        }}
      />

      {detail && conn ? (
        <Tabs
          value={activeTab}
          onValueChange={(value) =>
            handleTabChange(
              value === 'entities'
                ? 'entities'
                : value === 'inbound-routes'
                  ? 'inbound-routes'
                  : 'connection',
            )
          }
        >
          <TabsList variant="underline">
            <TabsTrigger value="connection" variant="underline">
              Connection
            </TabsTrigger>
            <TabsTrigger value="entities" variant="underline">
              Entities ({entities.length})
            </TabsTrigger>
            <TabsTrigger value="inbound-routes" variant="underline" className="gap-1.5">
              <Webhook aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Inbound Routes</span>
            </TabsTrigger>
          </TabsList>

          <TabsContent
            value="connection"
            forceMount
            hidden={activeTab !== 'connection'}
            className="mt-5 data-[state=inactive]:hidden"
          >
            <ConnectionSettingsTab
              conn={conn}
              health={health}
              canOperate={canOperate}
              canAdmin={canAdmin}
              onNavigate={onNavigate}
            />
          </TabsContent>

          <TabsContent value="entities" className="mt-5">
            <ConnectionEntitiesTab
              conn={conn}
              entities={entities}
              recentRuns={recentRuns}
              isFetching={detailQuery.isFetching}
              canOperate={canOperate}
              canAdmin={canAdmin}
              onRefresh={() => void detailQuery.refetch()}
              onNavigate={onNavigate}
            />
          </TabsContent>

          <TabsContent value="inbound-routes" className="mt-5 space-y-6">
            <ConnectionInboundRoutesTab
              connectionId={conn.id}
              connectionSlug={conn.slug}
              connectionName={conn.name}
              entities={entities}
              canOperate={canOperate}
              canAdmin={canAdmin}
            />
          </TabsContent>
        </Tabs>
      ) : null}
    </div>
  );
}
