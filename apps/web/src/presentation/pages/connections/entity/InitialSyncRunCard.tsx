import {
  Button,
  CopyableCodeCell,
  FormSection,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import React from 'react';
import { type ConnectionEntityConfig, SyncFromWindow, type SyncRun } from '../../../../domain';
import { type CockpitNavigateFn, ReadOnlyFieldGrid } from '../../../shared';
import { SYNC_FROM_LABELS } from '../entity-sync-helpers';
import { ENTITY_RUNS_PAGE_CAP, formatRunDuration, syncRunTone } from './entity-helpers';

export interface InitialSyncRunCardProps {
  readonly entity: ConnectionEntityConfig;
  readonly initialSyncRun: SyncRun | null;
  readonly initialSyncArchived: boolean;
  readonly onNavigate: CockpitNavigateFn;
}

export function InitialSyncRunCard({
  entity,
  initialSyncRun,
  initialSyncArchived,
  onNavigate,
}: InitialSyncRunCardProps): React.JSX.Element {
  return (
    <FormSection
      title="1. Initial Sync (Historical Backfill)"
      description="One-time historical baseline load before ongoing incremental or webhook syncs begin."
      actions={
        initialSyncRun ? (
          <div className="flex items-center gap-2">
            <StatusBadge label={initialSyncRun.status} tone={syncRunTone(initialSyncRun.status)} />
            {initialSyncRun.temporalWorkflowId ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => {
                  if (initialSyncRun.temporalWorkflowId) {
                    onNavigate({
                      to: '/workflows/$workflowId',
                      workflowId: initialSyncRun.temporalWorkflowId,
                    });
                  }
                }}
              >
                View Workflow
              </Button>
            ) : null}
          </div>
        ) : initialSyncArchived ? (
          <StatusBadge label="COMPLETED" tone={StatusTone.HEALTHY} />
        ) : (
          <StatusBadge label="NOT SYNCED" tone={StatusTone.NEUTRAL} />
        )
      }
    >
      {initialSyncRun ? (
        <ReadOnlyFieldGrid
          items={[
            {
              key: 'initialRunId',
              label: 'Run ID',
              value: <CopyableCodeCell value={initialSyncRun.id} label="Run ID" />,
            },
            {
              key: 'initialWindow',
              label: 'Backfill Window',
              value: (
                <span className="text-sm font-medium text-foreground">
                  {entity.syncFrom === SyncFromWindow.CUSTOM && entity.syncFromAtUtc
                    ? `Since ${formatLocalTimestamp(entity.syncFromAtUtc)}`
                    : SYNC_FROM_LABELS[entity.syncFrom]}
                </span>
              ),
            },
            {
              key: 'initialCounts',
              label: 'Fetched / Synced / Failed',
              value: (
                <span className="font-mono text-sm tabular-nums text-foreground">
                  {initialSyncRun.recordsFetched.toLocaleString()} /{' '}
                  {initialSyncRun.recordsSynced.toLocaleString()} /{' '}
                  <span
                    className={
                      initialSyncRun.recordsFailed > 0
                        ? 'font-semibold text-status-critical-fg'
                        : 'text-muted-foreground'
                    }
                  >
                    {initialSyncRun.recordsFailed.toLocaleString()}
                  </span>
                </span>
              ),
            },
            {
              key: 'initialTiming',
              label: 'Started & Duration',
              value: (
                <div title={formatUtcTimestamp(initialSyncRun.startedAtUtc)} className="flex flex-col">
                  <span className="font-mono text-xs tabular-nums text-foreground">
                    {formatLocalTimestamp(initialSyncRun.startedAtUtc)}
                  </span>
                  <span className="text-xs text-muted-foreground">
                    {formatRelativeTime(initialSyncRun.startedAtUtc)} · Duration{' '}
                    {formatRunDuration(initialSyncRun.startedAtUtc, initialSyncRun.completedAtUtc)}
                  </span>
                </div>
              ),
            },
          ]}
        />
      ) : initialSyncArchived ? (
        <p className="text-sm text-muted-foreground">
          Initial backfill completed earlier (showing the {ENTITY_RUNS_PAGE_CAP} most recent
          ongoing sync runs below).
        </p>
      ) : (
        <p className="text-sm text-muted-foreground">
          Initial backfill has not been run yet. Click{' '}
          <span className="font-medium text-foreground">Initial Sync</span> above to pull the
          historical baseline.
        </p>
      )}
    </FormSection>
  );
}
