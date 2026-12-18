import { Button, Skeleton, Tabs, TabsContent, TabsList, TabsTrigger } from '@integrena/ui';
import { Database, History, Settings2, Table2 } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import { useConnectionDetail, useEntityRuns, useOperatorSession } from '../../application';
import { canExecuteReplay, canOperateCockpit, SyncMode, SyncStrategy } from '../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, formatInteger } from '../shared';
import { parseEntitySchema } from './connections/entity/entity-helpers';
import { EntityDataTab } from './connections/entity/EntityDataTab';
import { EntityDetailHeader } from './connections/entity/EntityDetailHeader';
import { EntityRunsTab } from './connections/entity/EntityRunsTab';
import { EntitySchemaTab } from './connections/entity/EntitySchemaTab';
import { EntitySettingsTab } from './connections/entity/EntitySettingsTab';
import { useEntityDetailActions } from './connections/entity/use-entity-detail-actions';

export interface EntityDetailPageProps {
  readonly connectionId: string;
  readonly entityId: string;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntityDetailPage({
  connectionId,
  entityId,
  onNavigate,
}: EntityDetailPageProps): React.JSX.Element {
  const detailQuery = useConnectionDetail(connectionId);
  const conn = detailQuery.data?.connection;
  const entity = useMemo(
    () => detailQuery.data?.entities.find((item) => item.id === entityId) ?? null,
    [detailQuery.data?.entities, entityId],
  );
  const runsQuery = useEntityRuns(connectionId, entityId, {
    watchSchedule: Boolean(entity?.isEnabled && entity.syncMode === SyncMode.SCHEDULED),
  });
  const session = useOperatorSession();
  const canOperate = canOperateCockpit(session.capabilities);
  const canAdmin = canExecuteReplay(session.capabilities);
  const runs = runsQuery.data ?? [];

  const [activeTab, setActiveTab] = useState<'data' | 'schema' | 'runs' | 'settings'>('data');
  const [unfilteredRecordsTotal, setUnfilteredRecordsTotal] = useState<number | null>(null);
  useEffect(() => {
    setActiveTab('data');
    setUnfilteredRecordsTotal(null);
  }, [connectionId, entityId]);

  const parsedSchema = useMemo(
    () =>
      entity
        ? parseEntitySchema(entity.entitySchema)
        : { primaryKey: null, cursorField: null, fields: [] },
    [entity],
  );

  const actions = useEntityDetailActions({
    connectionId,
    entityId,
    entity,
    runs,
    detailRefetch: detailQuery.refetch,
    runsRefetch: runsQuery.refetch,
  });

  if (detailQuery.isLoading) {
    return (
      <div className="space-y-4">
        <Skeleton className="h-12 rounded-lg" />
        <Skeleton className="h-24 rounded-lg" />
        <Skeleton className="h-64 rounded-lg" />
      </div>
    );
  }

  const entityTotalCount = unfilteredRecordsTotal ?? entity?.totalRecordsSynced ?? 0;

  return (
    <div className="space-y-6">
      <EntityDetailHeader
        connectionId={connectionId}
        entityId={entityId}
        conn={conn}
        entity={entity}
        latestRun={actions.latestRun}
        entityTotalCount={entityTotalCount}
        isFetching={detailQuery.isFetching || runsQuery.isFetching}
        canOperate={canOperate}
        canStop={actions.canStop}
        hasActiveRun={actions.hasActiveRun}
        isPausePending={actions.isPausePending}
        isStopPending={actions.isStopPending}
        isSyncPending={actions.isSyncPending}
        onRefresh={() => {
          void detailQuery.refetch();
          void runsQuery.refetch();
          actions.invalidateEntityRecords();
        }}
        onTogglePaused={actions.handleTogglePaused}
        onStopSync={() => void actions.handleStopSync()}
        onSyncNow={() => void actions.handleSyncNow()}
        onNavigate={onNavigate}
      />

      <ApiProblemBanner
        problem={detailQuery.problem ?? actions.mutationProblem}
        onRetry={() => {
          if (detailQuery.problem) void detailQuery.refetch();
          else actions.resetMutations();
        }}
      />

      {detailQuery.data && !entity ? (
        <div className="flex min-h-[220px] flex-col items-center justify-center rounded-lg border border-dashed border-border bg-muted/15 p-8 text-center">
          <h3 className="text-sm font-semibold text-foreground">Entity Not Found</h3>
          <Button
            type="button"
            variant="outline"
            size="sm"
            className="mt-4"
            onClick={() =>
              onNavigate({ to: '/connections/$connectionId', connectionId, tab: 'entities' })
            }
          >
            Back to Connection
          </Button>
        </div>
      ) : entity ? (
        <Tabs
          key={entityId}
          value={activeTab}
          onValueChange={(value) =>
            setActiveTab(
              value === 'schema'
                ? 'schema'
                : value === 'runs'
                  ? 'runs'
                  : value === 'settings'
                    ? 'settings'
                    : 'data',
            )
          }
        >
          <TabsList variant="underline">
            <TabsTrigger value="data" variant="underline" className="gap-1.5">
              <Database aria-hidden="true" className="h-4 w-4" />
              <span>Data ({formatInteger(entityTotalCount)})</span>
            </TabsTrigger>
            <TabsTrigger value="schema" variant="underline" className="gap-1.5">
              <Table2 aria-hidden="true" className="h-4 w-4" />
              <span>Schema ({parsedSchema.fields.length})</span>
            </TabsTrigger>
            <TabsTrigger value="runs" variant="underline" className="gap-1.5">
              <History aria-hidden="true" className="h-4 w-4" />
              <span>Sync Runs ({runs.length})</span>
            </TabsTrigger>
            <TabsTrigger value="settings" variant="underline" className="gap-1.5">
              <Settings2 aria-hidden="true" className="h-4 w-4" />
              <span>Settings &amp; Watermark</span>
            </TabsTrigger>
          </TabsList>

          <TabsContent value="data" className="mt-5">
            <EntityDataTab
              connectionId={connectionId}
              entity={entity}
              schemaPrimaryKey={parsedSchema.primaryKey}
              onUnfilteredTotalChange={setUnfilteredRecordsTotal}
              onNavigate={onNavigate}
            />
          </TabsContent>

          <TabsContent value="schema" className="mt-5">
            <EntitySchemaTab
              entity={entity}
              primaryKey={parsedSchema.primaryKey}
              cursorField={parsedSchema.cursorField}
              fields={parsedSchema.fields}
            />
          </TabsContent>

          <TabsContent value="runs" className="mt-5">
            <EntityRunsTab
              entity={entity}
              runs={runs}
              isLoading={runsQuery.isLoading}
              problem={runsQuery.problem}
              canOperate={canOperate}
              isStopPending={actions.isStopPending}
              isSyncPending={actions.isSyncPending}
              onRetryFetch={() => void runsQuery.refetch()}
              onStopSync={actions.handleStopSync}
              onSyncNow={actions.handleSyncNow}
              onNavigate={onNavigate}
            />
          </TabsContent>

          <TabsContent
            value="settings"
            forceMount
            hidden={activeTab !== 'settings'}
            className="mt-5 data-[state=inactive]:hidden"
          >
            <EntitySettingsTab
              connectionId={connectionId}
              entity={entity}
              canOperate={canOperate}
              canAdmin={canAdmin}
              hasActiveRun={actions.hasActiveRun}
              isSyncPending={actions.isSyncPending}
              onSyncFullRefresh={() => actions.handleSyncNow(SyncStrategy.FULL_REFRESH)}
              onDetailMutated={() => void detailQuery.refetch()}
              onNavigate={onNavigate}
            />
          </TabsContent>
        </Tabs>
      ) : null}
    </div>
  );
}
