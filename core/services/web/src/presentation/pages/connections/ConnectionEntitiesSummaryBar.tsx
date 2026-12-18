import {
  Button,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  Input,
  StatCard,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import { Compass, Play, RefreshCw, Search } from 'lucide-react';
import React from 'react';
import type { ConnectionEntitySummary } from './entity-sync-helpers';

export interface ConnectionEntitiesSummaryBarProps {
  readonly summary: ConnectionEntitySummary;
  readonly entityCount: number;
  readonly selectedEnabledCount: number;
  readonly entitySearch: string;
  readonly isFetching: boolean;
  readonly isSyncingSelected: boolean;
  readonly canOperate: boolean;
  readonly supportsDiscovery: boolean;
  readonly onSearchChange: (value: string) => void;
  readonly onRefresh: () => void;
  readonly onOpenDiscover: () => void;
  readonly onSyncSelected: () => void;
}

export function ConnectionEntitiesSummaryBar({
  summary,
  entityCount,
  selectedEnabledCount,
  entitySearch,
  isFetching,
  isSyncingSelected,
  canOperate,
  supportsDiscovery,
  onSearchChange,
  onRefresh,
  onOpenDiscover,
  onSyncSelected,
}: ConnectionEntitiesSummaryBarProps): React.JSX.Element {
  return (
    <>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2.5">
          <h2 className="text-base font-semibold text-foreground">Entities</h2>
          {summary.activeSyncCount > 0 ? (
            <StatusBadge tone={StatusTone.REPLAY} label={`${summary.activeSyncCount} Syncing`} />
          ) : summary.failedCount > 0 ? (
            <StatusBadge tone={StatusTone.CRITICAL} label={`${summary.failedCount} Failed`} />
          ) : null}
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={isFetching}
            onClick={onRefresh}
            className="gap-1.5"
          >
            <RefreshCw aria-hidden="true" className={`h-3.5 w-3.5 ${isFetching ? 'animate-spin' : ''}`} />
            <span>Refresh</span>
          </Button>
          {canOperate && supportsDiscovery ? (
            <Button type="button" variant="outline" size="sm" onClick={onOpenDiscover} className="gap-1.5">
              <Compass aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Discover Entities</span>
            </Button>
          ) : null}
          {canOperate ? (
            <Button
              type="button"
              size="sm"
              disabled={selectedEnabledCount === 0 || isSyncingSelected}
              onClick={onSyncSelected}
              className="gap-1.5 shadow-xs"
            >
              <Play aria-hidden="true" className="h-3.5 w-3.5 fill-current" />
              <span>Sync Selected ({selectedEnabledCount})</span>
            </Button>
          ) : null}
        </div>
      </div>

      {summary.total > 0 ? (
        <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
          <StatCard title="Subscribed Entities" value={summary.total} subtitle={`${summary.enabledCount} active`} />
          <StatCard title="Automated Syncs" value={summary.automatedCount} subtitle="active" />
          <StatCard title="Records Synced" value={summary.totalRecords.toLocaleString()} />
          <StatCard
            title="Last Sync"
            value={summary.latestSyncedIso ? formatRelativeTime(summary.latestSyncedIso) : 'Never'}
            subtitle={
              summary.latestSyncedIso ? (
                <span title={formatUtcTimestamp(summary.latestSyncedIso)} className="font-mono text-[11px] tabular-nums">
                  {formatLocalTimestamp(summary.latestSyncedIso)}
                </span>
              ) : undefined
            }
          />
        </div>
      ) : null}

      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div className="relative w-full sm:w-80">
          <Search aria-hidden="true" className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground" />
          <Input
            aria-label="Search subscribed entities"
            value={entitySearch}
            onChange={(e) => onSearchChange(e.target.value)}
            placeholder="Search entities or canonical type..."
            className="pl-9"
          />
        </div>
        <span className="text-xs tabular-nums text-muted-foreground">
          {canOperate
            ? `${selectedEnabledCount} of ${entityCount} selected`
            : `${entityCount} subscribed ${entityCount === 1 ? 'entity' : 'entities'}`}
        </span>
      </div>
    </>
  );
}
