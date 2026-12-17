import { Button, DataTable } from '@integrena/ui';
import { Compass, Database } from 'lucide-react';
import React, { useCallback, useMemo, useState } from 'react';
import {
  type ConnectionEntityConfig,
  type ConnectionSpec,
  getProtocolEndpointMeta,
  type SyncRun,
} from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn } from '../../shared';
import { ConnectionEntitiesSummaryBar } from './ConnectionEntitiesSummaryBar';
import { DiscoverEntitiesSheet } from './DiscoverEntitiesSheet';
import {
  buildLatestRunMap,
  computeEntitySummary,
  partitionEntitiesForSync,
} from './entity-sync-helpers';
import { EntitySyncTableSection } from './EntitySyncTableSection';
import { buildInitialEntityColumns } from './initial-entity-columns';
import { InitialSyncSheet } from './InitialSyncSheet';
import { buildOngoingEntityColumns } from './ongoing-entity-columns';
import { OngoingSyncSheet } from './OngoingSyncSheet';
import { RemoveEntityDialog } from './RemoveEntityDialog';
import { ResetEntityCheckpointDialog } from './ResetEntityCheckpointDialog';
import { useConnectionEntityActions } from './use-connection-entity-actions';

export interface ConnectionEntitiesTabProps {
  readonly conn: ConnectionSpec;
  readonly entities: readonly ConnectionEntityConfig[];
  readonly recentRuns: readonly SyncRun[];
  readonly isFetching: boolean;
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly onRefresh: () => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function ConnectionEntitiesTab({
  conn,
  entities,
  recentRuns,
  isFetching,
  canOperate,
  canAdmin,
  onRefresh,
  onNavigate,
}: ConnectionEntitiesTabProps): React.JSX.Element {
  const actions = useConnectionEntityActions(conn.id, entities);
  const [entitySearch, setEntitySearch] = useState('');
  const [discoverOpen, setDiscoverOpen] = useState(false);
  const [initialSyncEntity, setInitialSyncEntity] = useState<ConnectionEntityConfig | null>(null);
  const [ongoingSyncEntity, setOngoingSyncEntity] = useState<ConnectionEntityConfig | null>(null);
  const [resetTarget, setResetTarget] = useState<ConnectionEntityConfig | null>(null);
  const [removeTarget, setRemoveTarget] = useState<ConnectionEntityConfig | null>(null);

  const supportsDiscovery = getProtocolEndpointMeta(conn.protocol).supportsDiscovery;
  const latestRunByEntityId = useMemo(() => buildLatestRunMap(recentRuns), [recentRuns]);
  const summary = useMemo(
    () => computeEntitySummary(entities, latestRunByEntityId),
    [entities, latestRunByEntityId],
  );
  const groups = useMemo(
    () => partitionEntitiesForSync(entities, entitySearch, actions.selectedEntityIds),
    [actions.selectedEntityIds, entities, entitySearch],
  );

  const { resetSync } = actions;
  const handleOpenInitialSync = useCallback(
    (entity: ConnectionEntityConfig): void => {
      resetSync();
      setInitialSyncEntity(entity);
    },
    [resetSync],
  );

  const initialColumns = useMemo(
    () =>
      buildInitialEntityColumns({
        connectionId: conn.id,
        canOperate,
        allSelected: groups.allPendingSelected,
        someSelected: groups.somePendingSelected,
        selectableGroup: groups.selectablePending,
        selectedEntityIds: actions.selectedEntityIds,
        latestRunByEntityId,
        syncingEntityId: actions.syncingEntityId,
        isSyncingSelected: actions.isSyncingSelected,
        isStopPending: actions.isStopPending,
        onNavigate,
        onToggleSelectGroup: actions.handleToggleSelectGroup,
        onToggleEntitySelection: actions.handleToggleEntitySelection,
        onOpenInitialSync: handleOpenInitialSync,
        onStopEntity: actions.handleStopEntity,
        onToggleEntityEnabled: actions.handleToggleEntityEnabled,
        onRequestRemove: setRemoveTarget,
      }),
    [
      actions.handleStopEntity, actions.handleToggleEntityEnabled,
      actions.handleToggleEntitySelection, actions.handleToggleSelectGroup,
      actions.isStopPending, actions.isSyncingSelected, actions.selectedEntityIds,
      actions.syncingEntityId, canOperate, conn.id, groups.allPendingSelected,
      groups.selectablePending, groups.somePendingSelected, handleOpenInitialSync,
      latestRunByEntityId, onNavigate,
    ],
  );

  const ongoingColumns = useMemo(
    () =>
      buildOngoingEntityColumns({
        connectionId: conn.id,
        canOperate,
        canAdmin,
        allSelected: groups.allOngoingSelected,
        someSelected: groups.someOngoingSelected,
        selectableGroup: groups.selectableOngoing,
        selectedEntityIds: actions.selectedEntityIds,
        latestRunByEntityId,
        syncingEntityId: actions.syncingEntityId,
        isSyncingSelected: actions.isSyncingSelected,
        isStopPending: actions.isStopPending,
        onNavigate,
        onToggleSelectGroup: actions.handleToggleSelectGroup,
        onToggleEntitySelection: actions.handleToggleEntitySelection,
        onOpenOngoingSync: setOngoingSyncEntity,
        onSyncEntityNow: actions.handleSyncEntityNow,
        onStopEntity: actions.handleStopEntity,
        onToggleEntityEnabled: actions.handleToggleEntityEnabled,
        onRequestReset: setResetTarget,
        onRequestRemove: setRemoveTarget,
      }),
    [
      actions.handleStopEntity, actions.handleSyncEntityNow, actions.handleToggleEntityEnabled,
      actions.handleToggleEntitySelection, actions.handleToggleSelectGroup,
      actions.isStopPending, actions.isSyncingSelected, actions.selectedEntityIds,
      actions.syncingEntityId, canAdmin, canOperate, conn.id, groups.allOngoingSelected,
      groups.selectableOngoing, groups.someOngoingSelected, latestRunByEntityId, onNavigate,
    ],
  );

  return (
    <div className="space-y-4">
      <ApiProblemBanner problem={actions.problem} onRetry={actions.clearErrors} />
      <ConnectionEntitiesSummaryBar
        summary={summary}
        entityCount={entities.length}
        selectedEnabledCount={groups.selectedEnabledCount}
        entitySearch={entitySearch}
        isFetching={isFetching}
        isSyncingSelected={actions.isSyncingSelected}
        canOperate={canOperate}
        supportsDiscovery={supportsDiscovery}
        onSearchChange={setEntitySearch}
        onRefresh={onRefresh}
        onOpenDiscover={() => setDiscoverOpen(true)}
        onSyncSelected={() => void actions.handleSyncSelected()}
      />

      {groups.filtered.length === 0 ? (
        <DataTable
          variant="grid"
          density="compact"
          maxHeight="320px"
          columns={ongoingColumns}
          data={[]}
          getRowId={(e) => e.id}
          ariaLabel="Subscribed entities table"
          emptyIcon={<Database aria-hidden="true" className="h-6 w-6" />}
          emptyTitle={
            entities.length > 0
              ? 'No matching entities'
              : supportsDiscovery
                ? 'No entities subscribed yet'
                : `${conn.protocol} connections do not use pull entity discovery`
          }
          emptyAction={
            entities.length === 0 && canOperate && supportsDiscovery ? (
              <Button type="button" size="sm" onClick={() => setDiscoverOpen(true)} className="gap-1.5">
                <Compass aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Discover Entities</span>
              </Button>
            ) : undefined
          }
        />
      ) : (
        <div className="space-y-6">
          {groups.pendingInitial.length > 0 ? (
            <EntitySyncTableSection
              headingId="initial-sync-section-heading"
              title="Initial Sync (Pending Backfill)"
              description="Run a one-time historical backfill first. Completed entities move automatically to Ongoing Sync below."
              connectionId={conn.id}
              entities={groups.pendingInitial}
              columns={initialColumns}
              maxHeight="420px"
              ariaLabel="Entities pending initial sync"
              emptyTitle="No entities pending initial sync"
              onNavigate={onNavigate}
            />
          ) : null}
          {groups.ongoing.length > 0 ? (
            <EntitySyncTableSection
              headingId="ongoing-sync-section-heading"
              title="Ongoing Sync (Active Entities)"
              description="Initial backfill complete. Click an entity to inspect per-interval sync runs, or configure scheduled pulls and real-time webhooks."
              connectionId={conn.id}
              entities={groups.ongoing}
              columns={ongoingColumns}
              maxHeight="520px"
              ariaLabel="Active entities ongoing sync"
              emptyTitle="No active synced entities yet"
              onNavigate={onNavigate}
            />
          ) : null}
        </div>
      )}

      <DiscoverEntitiesSheet connectionId={conn.id} open={discoverOpen} onOpenChange={setDiscoverOpen} />
      <InitialSyncSheet
        connectionId={conn.id}
        entity={initialSyncEntity}
        syncProblem={actions.syncProblem}
        onTriggerSync={actions.handleSyncEntityNow}
        onClose={() => {
          actions.resetSync();
          setInitialSyncEntity(null);
        }}
      />
      <OngoingSyncSheet connectionId={conn.id} entity={ongoingSyncEntity} onClose={() => setOngoingSyncEntity(null)} />
      <ResetEntityCheckpointDialog connectionId={conn.id} entity={resetTarget} onClose={() => setResetTarget(null)} />
      <RemoveEntityDialog connectionId={conn.id} entity={removeTarget} onClose={() => setRemoveTarget(null)} />
    </div>
  );
}
