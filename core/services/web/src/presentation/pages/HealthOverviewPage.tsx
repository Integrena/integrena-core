import { Button, PageHeader, Skeleton, StatCard } from '@integrena/ui';
import { Activity, AlertTriangle, ArrowRight, Layers, RefreshCw, Send, Zap } from 'lucide-react';
import React from 'react';
import { useHealthOverview, useWorkflows } from '../../application';
import { KnownDataEntityKey } from '../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, formatInteger, formatPercentage } from '../shared';
import { HealthQuickSearchCard } from './health/HealthQuickSearchCard';
import { RecentActivitySection } from './health/RecentActivitySection';
import { RowReconciliationCard } from './health/RowReconciliationCard';

export interface HealthOverviewPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

export function HealthOverviewPage({ onNavigate }: HealthOverviewPageProps): React.JSX.Element {
  const healthQuery = useHealthOverview();
  const workflowsQuery = useWorkflows({ pageSize: 8 });
  const overview = healthQuery.data;
  const isRefreshing = healthQuery.isFetching || workflowsQuery.isFetching;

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

      <HealthQuickSearchCard onNavigate={onNavigate} />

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
            <RowReconciliationCard overview={overview} />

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

      <RecentActivitySection
        workflows={workflowsQuery.data?.items ?? []}
        isLoading={workflowsQuery.isLoading}
        problem={workflowsQuery.problem}
        onRetry={() => void workflowsQuery.refetch()}
        onNavigate={onNavigate}
      />
    </div>
  );
}
