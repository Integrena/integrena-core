import {
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  CopyableIdPill,
  DataTable,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  Input,
  PageHeader,
  Skeleton,
  StatCard,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  CheckCircle2,
  ChevronRight,
  Layers,
  RefreshCw,
  Search,
  Send,
  Zap,
} from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useHealthOverview, useWorkflows } from '../../application';
import { KnownDataEntityKey, type WorkflowExecutionSummary } from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatInteger,
  formatPercentage,
  mapOpsStatusTone,
} from '../shared';

export interface HealthOverviewPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

export function HealthOverviewPage({ onNavigate }: HealthOverviewPageProps): React.JSX.Element {
  const healthQuery = useHealthOverview();
  const workflowsQuery = useWorkflows({ pageSize: 8 });
  const [quickSearch, setQuickSearch] = useState('');

  const handleQuickSearch = (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const trimmed = quickSearch.trim();
    if (trimmed) {
      onNavigate({ to: '/lineage', q: trimmed });
    }
  };

  const overview = healthQuery.data;
  const accountedRows = overview
    ? overview.validRows24h + overview.quarantinedRows24h + overview.duplicateRows24h
    : 0;
  const isZeroLossBalanced = overview ? overview.rawRows24h === accountedRows : true;
  const isRefreshing = healthQuery.isFetching || workflowsQuery.isFetching;

  const totalBarBase = overview ? Math.max(overview.rawRows24h, accountedRows, 1) : 1;
  const validPct = overview ? Math.min(100, (overview.validRows24h / totalBarBase) * 100) : 0;
  const quarPct = overview
    ? Math.min(100 - validPct, (overview.quarantinedRows24h / totalBarBase) * 100)
    : 0;
  const dupPct = overview
    ? Math.min(100 - validPct - quarPct, (overview.duplicateRows24h / totalBarBase) * 100)
    : 0;

  const recentWorkflows = workflowsQuery.data?.items ?? [];

  const activityColumns = useMemo<ColumnDef<WorkflowExecutionSummary>[]>(
    () => [
      {
        accessorKey: 'workflowType',
        header: 'Workflow',
        cell: ({ row }) => (
          <div className="min-w-0">
            <div
              title={row.original.workflowType}
              className="truncate text-xs font-semibold text-foreground"
            >
              {row.original.displayName ?? row.original.workflowType}
            </div>
            <CopyableIdPill value={row.original.workflowId} truncateLength={28} />
          </div>
        ),
      },
      {
        accessorKey: 'status',
        header: 'Status',
        size: 140,
        cell: ({ row }) => (
          <StatusBadge
            label={row.original.status}
            tone={mapOpsStatusTone(row.original.status)}
          />
        ),
      },
      {
        accessorKey: 'taskQueue',
        header: 'Queue',
        size: 160,
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground">{row.original.taskQueue}</span>
        ),
      },
      {
        accessorKey: 'startTimeUtc',
        header: 'Started',
        size: 190,
        cell: ({ row }) =>
          row.original.startTimeUtc ? (
            <div title={formatUtcTimestamp(row.original.startTimeUtc)} className="flex flex-col">
              <span className="font-mono text-xs tabular-nums text-foreground">
                {formatLocalTimestamp(row.original.startTimeUtc)}
              </span>
              <span className="text-[11px] text-muted-foreground">
                {formatRelativeTime(row.original.startTimeUtc)}
              </span>
            </div>
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          ),
      },
      {
        id: 'open',
        header: () => <span className="sr-only">Inspect</span>,
        size: 48,
        meta: { stopRowClick: true },
        cell: ({ row }) => (
          <div className="flex justify-end">
            <Button
              type="button"
              variant="ghost"
              size="icon"
              className="h-7 w-7 text-muted-foreground"
              aria-label={`Inspect workflow ${row.original.workflowId}`}
              onClick={() =>
                onNavigate({
                  to: '/workflows/$workflowId',
                  workflowId: row.original.workflowId,
                })
              }
            >
              <ChevronRight aria-hidden="true" className="h-4 w-4" />
            </Button>
          </div>
        ),
      },
    ],
    [onNavigate],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title="Dashboard"
        actions={
          <>
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isRefreshing}
              onClick={() => {
                void healthQuery.refetch();
                void workflowsQuery.refetch();
              }}
              className="h-8 gap-1.5 text-xs"
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${isRefreshing ? 'animate-spin' : ''}`}
              />
              <span>Refresh</span>
            </Button>
            <Button
              type="button"
              size="sm"
              onClick={() => onNavigate({ to: '/explorer' })}
              className="h-8 gap-1.5 text-xs"
            >
              <span>Data Explorer</span>
              <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          </>
        }
      />

      {/* Quick Lineage Search */}
      <Card>
        <CardContent className="p-3.5">
          <form
            onSubmit={handleQuickSearch}
            className="flex flex-col gap-2 sm:flex-row sm:items-center"
          >
            <div className="relative flex-1">
              <Search
                aria-hidden="true"
                className="pointer-events-none absolute top-1/2 left-3 h-4 w-4 -translate-y-1/2 text-muted-foreground"
              />
              <Input
                aria-label="Global lineage search"
                className="pl-9 font-mono text-xs"
                placeholder="Search by Meter Serial, Batch ID, Correlation ID, or External ACK..."
                value={quickSearch}
                onChange={(event) => setQuickSearch(event.target.value)}
              />
            </div>
            <Button
              type="submit"
              variant="secondary"
              size="sm"
              disabled={!quickSearch.trim()}
              className="h-9 shrink-0 px-4"
            >
              Trace Lineage
            </Button>
          </form>
        </CardContent>
      </Card>

      <ApiProblemBanner
        problem={healthQuery.problem}
        onRetry={() => void healthQuery.refetch()}
        titlePrefix="Health Telemetry Failed"
      />

      {healthQuery.isLoading ? (
        <div className="space-y-4">
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
            {Array.from({ length: 4 }, (_, idx) => (
              <Skeleton key={idx} className="h-24 rounded-lg" />
            ))}
          </div>
          <Skeleton className="h-36 rounded-lg" />
        </div>
      ) : overview ? (
        <>
          <section aria-label="Summary" className="space-y-3">
            <h2 className="text-base font-semibold tracking-tight text-foreground">Summary</h2>
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
              <StatCard
                title="Interval Completeness (24h)"
                value={formatPercentage(overview.intervalCompletenessPct)}
                subtitle={`${formatInteger(overview.validRows24h)} validated / ${formatInteger(overview.rawRows24h)} received`}
                tone={
                  overview.intervalCompletenessPct !== null &&
                  overview.intervalCompletenessPct >= 99
                    ? 'healthy'
                    : overview.intervalCompletenessPct !== null &&
                        overview.intervalCompletenessPct < 95
                      ? 'warning'
                      : 'default'
                }
                icon={<Activity aria-hidden="true" />}
                onClick={() => onNavigate({ to: '/quarantine' })}
              />
              <StatCard
                title="Active Extractions"
                value={formatInteger(overview.activeExtractionJobs)}
                subtitle="Running data pulls"
                icon={<Layers aria-hidden="true" />}
                onClick={() => onNavigate({ to: '/extractions' })}
              />
              <StatCard
                title="Quarantined Records (24h)"
                value={formatInteger(overview.quarantinedRows24h)}
                subtitle={`${formatInteger(overview.duplicateRows24h)} duplicates filtered`}
                tone={overview.quarantinedRows24h > 0 ? 'warning' : 'healthy'}
                icon={<AlertTriangle aria-hidden="true" />}
                onClick={() => onNavigate({ to: '/quarantine' })}
              />
              <StatCard
                title="Open / Escalated Meter Events"
                value={`${formatInteger(overview.openMeterEvents)} / ${formatInteger(overview.escalatedMeterEvents)}`}
                subtitle="Active device & grid alerts"
                tone={
                  overview.escalatedMeterEvents > 0
                    ? 'critical'
                    : overview.openMeterEvents > 0
                      ? 'warning'
                      : 'healthy'
                }
                icon={<Zap aria-hidden="true" />}
                onClick={() =>
                  onNavigate({ to: '/explorer', entityKey: KnownDataEntityKey.METER_EVENTS })
                }
              />
            </div>
          </section>

          <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
            <Card className="lg:col-span-2">
              <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-2 pb-3">
                <CardTitle className="flex items-center gap-2 text-sm font-semibold">
                  {isZeroLossBalanced ? (
                    <CheckCircle2 aria-hidden="true" className="h-4 w-4 text-status-healthy-fg" />
                  ) : (
                    <AlertTriangle aria-hidden="true" className="h-4 w-4 text-status-critical-fg" />
                  )}
                  <span>24-Hour Row Reconciliation</span>
                </CardTitle>
                <StatusBadge
                  label={isZeroLossBalanced ? 'ZERO-LOSS BALANCED' : 'DISCREPANCY DETECTED'}
                  tone={isZeroLossBalanced ? StatusTone.HEALTHY : StatusTone.CRITICAL}
                />
              </CardHeader>
              <CardContent className="space-y-4">
                <div
                  role="img"
                  aria-label="Row reconciliation distribution bar"
                  className="flex h-2.5 w-full overflow-hidden rounded-full bg-muted"
                >
                  {validPct > 0 ? (
                    <div
                      style={{ width: `${validPct}%` }}
                      className="bg-success transition-all"
                      title={`Validated: ${formatInteger(overview.validRows24h)}`}
                    />
                  ) : null}
                  {quarPct > 0 ? (
                    <div
                      style={{ width: `${quarPct}%` }}
                      className="bg-warning transition-all"
                      title={`Quarantined: ${formatInteger(overview.quarantinedRows24h)}`}
                    />
                  ) : null}
                  {dupPct > 0 ? (
                    <div
                      style={{ width: `${dupPct}%` }}
                      className="bg-muted-foreground/40 transition-all"
                      title={`Duplicates: ${formatInteger(overview.duplicateRows24h)}`}
                    />
                  ) : null}
                </div>

                <div className="grid grid-cols-2 gap-3 text-xs sm:grid-cols-4">
                  <div className="space-y-0.5">
                    <div className="text-muted-foreground">Received</div>
                    <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
                      {formatInteger(overview.rawRows24h)}
                    </div>
                  </div>
                  <div className="space-y-0.5">
                    <div className="flex items-center gap-1.5 text-muted-foreground">
                      <span className="h-2 w-2 rounded-full bg-success" />
                      <span>Validated</span>
                    </div>
                    <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
                      {formatInteger(overview.validRows24h)}
                    </div>
                  </div>
                  <div className="space-y-0.5">
                    <div className="flex items-center gap-1.5 text-muted-foreground">
                      <span className="h-2 w-2 rounded-full bg-warning" />
                      <span>Quarantined</span>
                    </div>
                    <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
                      {formatInteger(overview.quarantinedRows24h)}
                    </div>
                  </div>
                  <div className="space-y-0.5">
                    <div className="flex items-center gap-1.5 text-muted-foreground">
                      <span className="h-2 w-2 rounded-full bg-muted-foreground/40" />
                      <span>Duplicates</span>
                    </div>
                    <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
                      {formatInteger(overview.duplicateRows24h)}
                    </div>
                  </div>
                </div>
              </CardContent>
            </Card>

            <StatCard
              title="Failed Deliveries (24h)"
              value={formatInteger(overview.failedDeliveries24h)}
              subtitle={
                overview.failedDeliveries24h > 0
                  ? 'Click to inspect & replay failed deliveries'
                  : 'All outbound deliveries healthy'
              }
              tone={overview.failedDeliveries24h > 0 ? 'critical' : 'healthy'}
              icon={<Send aria-hidden="true" />}
              onClick={() => onNavigate({ to: '/deliveries' })}
              className="flex flex-col justify-center"
            />
          </div>
        </>
      ) : null}

      {/* Recent Workflow Activity */}
      <section aria-label="Recent Activity" className="space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h2 className="text-base font-semibold tracking-tight text-foreground">
            Recent Activity
          </h2>
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-8 gap-1 text-xs"
            onClick={() => onNavigate({ to: '/workflows' })}
          >
            <span>View all</span>
            <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        </div>

        <ApiProblemBanner
          problem={workflowsQuery.problem}
          onRetry={() => void workflowsQuery.refetch()}
          titlePrefix="Recent Workflow Activity Failed"
        />

        <DataTable
          variant="grid"
          maxHeight="none"
          columns={activityColumns}
          data={recentWorkflows}
          getRowId={(wf) => `${wf.workflowId}:${wf.runId}`}
          isLoading={workflowsQuery.isLoading}
          ariaLabel="Recent workflow activity"
          onRowClick={(wf) =>
            onNavigate({
              to: '/workflows/$workflowId',
              workflowId: wf.workflowId,
            })
          }
          emptyTitle="No recent workflow runs"
        />
      </section>
    </div>
  );
}
