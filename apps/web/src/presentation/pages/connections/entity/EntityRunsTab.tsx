import { type ApiProblem, Badge, DataTable } from '@integrena/ui';
import { History } from 'lucide-react';
import React, { useMemo } from 'react';
import {
  type ConnectionEntityConfig,
  SyncMode,
  type SyncRun,
  type SyncStrategyValue,
} from '../../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn } from '../../../shared';
import { formatScheduleLabel, hasCompletedInitialSync } from '../entity-sync-helpers';
import { ENTITY_RUNS_PAGE_CAP } from './entity-helpers';
import { buildEntityRunColumns } from './entity-run-columns';
import { InitialSyncRunCard } from './InitialSyncRunCard';

export interface EntityRunsTabProps {
  readonly entity: ConnectionEntityConfig;
  readonly runs: readonly SyncRun[];
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly canOperate: boolean;
  readonly isStopPending: boolean;
  readonly isSyncPending: boolean;
  readonly onRetryFetch: () => void;
  readonly onStopSync: () => Promise<void>;
  readonly onSyncNow: (strategyOverride?: SyncStrategyValue) => Promise<void>;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntityRunsTab({
  entity,
  runs,
  isLoading,
  problem,
  canOperate,
  isStopPending,
  isSyncPending,
  onRetryFetch,
  onStopSync,
  onSyncNow,
  onNavigate,
}: EntityRunsTabProps): React.JSX.Element {
  const { initialSyncRun, initialSyncArchived, ongoingSyncRuns } = useMemo(() => {
    if (runs.length === 0) {
      return {
        initialSyncRun: null,
        initialSyncArchived: false,
        ongoingSyncRuns: [] as readonly SyncRun[],
      };
    }
    if (runs.length >= ENTITY_RUNS_PAGE_CAP && hasCompletedInitialSync(entity)) {
      return { initialSyncRun: null, initialSyncArchived: true, ongoingSyncRuns: runs };
    }
    return {
      initialSyncRun: runs[runs.length - 1] ?? null,
      initialSyncArchived: false,
      ongoingSyncRuns: runs.slice(0, -1),
    };
  }, [entity, runs]);

  const runColumns = useMemo(
    () =>
      buildEntityRunColumns({
        canOperate,
        isEntityEnabled: entity.isEnabled,
        isStopPending,
        isSyncPending,
        onStopSync,
        onSyncNow,
      }),
    [canOperate, entity.isEnabled, isStopPending, isSyncPending, onStopSync, onSyncNow],
  );

  return (
    <div className="space-y-6">
      <ApiProblemBanner problem={problem} onRetry={onRetryFetch} />
      <InitialSyncRunCard
        entity={entity}
        initialSyncRun={initialSyncRun}
        initialSyncArchived={initialSyncArchived}
        onNavigate={onNavigate}
      />

      <section aria-labelledby="ongoing-runs-heading" className="space-y-2.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <div className="flex items-center gap-2">
              <h3 id="ongoing-runs-heading" className="text-sm font-semibold text-foreground">
                2. Ongoing Sync Runs
              </h3>
              <Badge variant="outline" className="font-mono text-xs tabular-nums">
                {ongoingSyncRuns.length}
              </Badge>
            </div>
            <p className="mt-0.5 text-xs text-muted-foreground">
              Every scheduled interval pull, real-time webhook delivery, and manual incremental sync
              executed after the initial backfill.
            </p>
          </div>
          <Badge variant="outline" className="text-xs">
            Mode: {formatScheduleLabel(entity)}
          </Badge>
        </div>

        <DataTable
          variant="grid"
          density="compact"
          columns={runColumns}
          data={ongoingSyncRuns}
          getRowId={(r) => r.id}
          ariaLabel={`${entity.sourceEntityName} ongoing sync runs`}
          isLoading={isLoading}
          onRowClick={(run) => {
            if (run.temporalWorkflowId) {
              onNavigate({ to: '/workflows/$workflowId', workflowId: run.temporalWorkflowId });
            }
          }}
          emptyIcon={<History aria-hidden="true" className="h-6 w-6" />}
          emptyTitle="No ongoing sync runs yet"
          emptyDescription={
            entity.syncMode === SyncMode.MANUAL
              ? 'Configure a Scheduled Pull or Real-Time Webhook in Settings, or click Sync Now to run an incremental update.'
              : `Ongoing sync is active (${formatScheduleLabel(entity)}). Each interval or webhook delivery will appear here.`
          }
        />
      </section>
    </div>
  );
}
