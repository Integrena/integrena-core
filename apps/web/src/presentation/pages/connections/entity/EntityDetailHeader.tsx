import {
  Badge,
  Button,
  formatLocalTimestamp,
  formatRelativeTime,
  PageHeader,
  StatCard,
} from '@integrena/ui';
import { Clock, Database, History, Layers, Loader2, Pause, Play, RefreshCw, Square } from 'lucide-react';
import React from 'react';
import {
  type ConnectionEntityConfig,
  type ConnectionSpec,
  SyncMode,
  type SyncRun,
  SyncRunStatus,
} from '../../../../domain';
import { type CockpitNavigateFn, ConnectorIcon, formatInteger } from '../../../shared';
import {
  formatScheduleLabel,
  hasCompletedInitialSync,
  SYNC_FROM_LABELS,
} from '../entity-sync-helpers';

export interface EntityDetailHeaderProps {
  readonly connectionId: string;
  readonly entityId: string;
  readonly conn: ConnectionSpec | undefined;
  readonly entity: ConnectionEntityConfig | null;
  readonly latestRun: SyncRun | null;
  readonly entityTotalCount: number;
  readonly isFetching: boolean;
  readonly canOperate: boolean;
  readonly canStop: boolean;
  readonly hasActiveRun: boolean;
  readonly isPausePending: boolean;
  readonly isStopPending: boolean;
  readonly isSyncPending: boolean;
  readonly onRefresh: () => void;
  readonly onTogglePaused: () => void;
  readonly onStopSync: () => void;
  readonly onSyncNow: () => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntityDetailHeader({
  connectionId,
  entityId,
  conn,
  entity,
  latestRun,
  entityTotalCount,
  isFetching,
  canOperate,
  canStop,
  hasActiveRun,
  isPausePending,
  isStopPending,
  isSyncPending,
  onRefresh,
  onTogglePaused,
  onStopSync,
  onSyncNow,
  onNavigate,
}: EntityDetailHeaderProps): React.JSX.Element {
  return (
    <>
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            {conn ? <ConnectorIcon connectorType={conn.vendor} label={conn.name} size="sm" /> : null}
            <span>{entity ? entity.sourceEntityName : `Entity ${entityId}`}</span>
            {entity ? (
              <Badge variant="outline" className="font-mono text-xs">
                {entity.canonicalEntityType}
              </Badge>
            ) : null}
          </span>
        }
        backButton={{
          label: conn ? `Back to ${conn.name}` : 'Back to Connection',
          onClick: () =>
            onNavigate({ to: '/connections/$connectionId', connectionId, tab: 'entities' }),
        }}
        actions={
          entity ? (
            <div className="flex flex-wrap items-center gap-2">
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={isFetching}
                onClick={onRefresh}
                className="gap-1.5"
              >
                <RefreshCw
                  aria-hidden="true"
                  className={`h-3.5 w-3.5 ${isFetching ? 'animate-spin' : ''}`}
                />
                <span>Refresh</span>
              </Button>
              {canOperate ? (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={isPausePending}
                  onClick={onTogglePaused}
                  className="gap-1.5"
                >
                  {entity.isEnabled ? (
                    <>
                      <Pause aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>Pause</span>
                    </>
                  ) : (
                    <>
                      <Play aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>Resume</span>
                    </>
                  )}
                </Button>
              ) : null}
              {canOperate && canStop ? (
                <Button
                  type="button"
                  variant="destructiveGhost"
                  size="sm"
                  disabled={isStopPending}
                  onClick={onStopSync}
                  className="gap-1.5"
                >
                  <Square aria-hidden="true" className="h-3 w-3" />
                  <span>Stop</span>
                </Button>
              ) : null}
              {canOperate ? (
                <Button
                  type="button"
                  variant={
                    !hasCompletedInitialSync(entity) || entity.syncMode === SyncMode.MANUAL
                      ? 'default'
                      : 'outline'
                  }
                  size="sm"
                  disabled={isSyncPending || hasActiveRun || !entity.isEnabled}
                  onClick={onSyncNow}
                  className="gap-1.5"
                >
                  {isSyncPending || hasActiveRun ? (
                    <Loader2 aria-hidden="true" className="h-3.5 w-3.5 animate-spin" />
                  ) : (
                    <Play aria-hidden="true" className="h-3.5 w-3.5" />
                  )}
                  <span>
                    {hasActiveRun
                      ? 'Syncing'
                      : !hasCompletedInitialSync(entity)
                        ? 'Initial Sync'
                        : entity.syncMode === SyncMode.MANUAL
                          ? 'Sync Now'
                          : 'Run Catch-Up'}
                  </span>
                </Button>
              ) : null}
            </div>
          ) : undefined
        }
      />

      {entity ? (
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
          <StatCard
            title="Initial Load"
            value={
              !entity.isEnabled
                ? 'Paused'
                : hasCompletedInitialSync(entity)
                  ? 'Loaded'
                  : 'Not Synced'
            }
            subtitle={SYNC_FROM_LABELS[entity.syncFrom]}
            icon={<Layers aria-hidden="true" />}
            tone={
              !entity.isEnabled
                ? 'default'
                : latestRun?.status === SyncRunStatus.FAILED
                  ? 'critical'
                  : hasCompletedInitialSync(entity)
                    ? 'healthy'
                    : 'default'
            }
          />
          <StatCard
            title="Records Synced"
            value={formatInteger(entityTotalCount)}
            icon={<Database aria-hidden="true" />}
          />
          <StatCard
            title="Last Synced"
            value={entity.lastSyncedAtUtc ? formatRelativeTime(entity.lastSyncedAtUtc) : 'Never'}
            subtitle={
              entity.lastSyncedAtUtc ? formatLocalTimestamp(entity.lastSyncedAtUtc) : undefined
            }
            icon={<Clock aria-hidden="true" />}
          />
          <StatCard
            title="Ongoing Sync"
            value={formatScheduleLabel(entity)}
            icon={<History aria-hidden="true" />}
          />
        </div>
      ) : null}
    </>
  );
}
