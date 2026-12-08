import {
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  formatUtcTimestamp,
  Input,
  PageHeader,
  Skeleton,
  StatCard,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Layers,
  RefreshCw,
  Search,
  Send,
  Zap,
} from 'lucide-react';
import React, { useState } from 'react';
import { useHealthOverview, usePipelines } from '../../application';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatInteger,
  formatPercentage,
  VisualPipelineCard,
} from '../shared';

export interface HealthOverviewPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

export function HealthOverviewPage({ onNavigate }: HealthOverviewPageProps): React.JSX.Element {
  const healthQuery = useHealthOverview();
  const pipelinesQuery = usePipelines();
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
  const isRefreshing = healthQuery.isFetching || pipelinesQuery.isFetching;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Grid Integration Health"
        description={
          overview
            ? `Utility Cell: ${overview.utilityId} (${overview.env}) · Auto-refresh 15s · Computed ${formatUtcTimestamp(overview.computedAtUtc)}`
            : 'Real-time 24-hour AMI interval completeness, extraction SLAs, storm outages, and outbound delivery health.'
        }
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={isRefreshing}
            onClick={() => {
              void healthQuery.refetch();
              void pipelinesQuery.refetch();
            }}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${isRefreshing ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <Card>
        <CardContent className="p-4">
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
                className="pl-9 font-mono text-sm"
                placeholder="Instant <2s Support Lookup: Meter Serial (M-100), Batch ID (ig_bat_...), Correlation ID, or External ACK..."
                value={quickSearch}
                onChange={(event) => setQuickSearch(event.target.value)}
              />
            </div>
            <Button type="submit" disabled={!quickSearch.trim()}>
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
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-5">
          {Array.from({ length: 5 }, (_, idx) => (
            <Skeleton key={idx} className="h-24 rounded-xl" />
          ))}
        </div>
      ) : overview ? (
        <>
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-5">
            <StatCard
              title="Interval Completeness (24h)"
              value={formatPercentage(overview.intervalCompletenessPct)}
              subtitle={`${formatInteger(overview.validRows24h)} valid / ${formatInteger(overview.rawRows24h)} raw`}
              icon={<Activity aria-hidden="true" />}
              onClick={() => onNavigate({ to: '/quarantine' })}
            />
            <StatCard
              title="Active Extractions"
              value={formatInteger(overview.activeExtractionJobs)}
              subtitle="Live Temporal orchestrations"
              icon={<Layers aria-hidden="true" />}
              onClick={() => onNavigate({ to: '/extractions' })}
            />
            <StatCard
              title="Quarantined Rows (24h)"
              value={formatInteger(overview.quarantinedRows24h)}
              subtitle={`${formatInteger(overview.duplicateRows24h)} duplicates filtered`}
              icon={<AlertTriangle aria-hidden="true" />}
              onClick={() => onNavigate({ to: '/quarantine' })}
            />
            <StatCard
              title="Open / Escalated Outages"
              value={`${formatInteger(overview.openOutages)} / ${formatInteger(overview.escalatedOutages)}`}
              subtitle="Storm & feeder escalations"
              icon={<Zap aria-hidden="true" />}
              onClick={() => onNavigate({ to: '/outages' })}
            />
            <StatCard
              title="Failed Deliveries (24h)"
              value={formatInteger(overview.failedDeliveries24h)}
              subtitle="MDM / OMS / CIS egress"
              icon={<Send aria-hidden="true" />}
              onClick={() => onNavigate({ to: '/deliveries' })}
            />
          </div>

          <Card>
            <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-2 pb-2">
              <CardTitle className="flex items-center gap-2 text-sm font-semibold">
                {isZeroLossBalanced ? (
                  <CheckCircle2 aria-hidden="true" className="h-4 w-4 text-status-healthy-fg" />
                ) : (
                  <AlertTriangle aria-hidden="true" className="h-4 w-4 text-status-critical-fg" />
                )}
                <span>24-Hour Zero-Loss Row Reconciliation</span>
              </CardTitle>
              <StatusBadge
                label={isZeroLossBalanced ? 'ZERO-LOSS BALANCED' : 'DISCREPANCY DETECTED'}
                tone={isZeroLossBalanced ? StatusTone.HEALTHY : StatusTone.CRITICAL}
              />
            </CardHeader>
            <CardContent className="flex flex-wrap items-center gap-6 text-xs">
              <div>
                <span className="text-muted-foreground">Bronze Raw:</span>{' '}
                <strong className="font-mono tabular-nums">
                  {formatInteger(overview.rawRows24h)}
                </strong>
              </div>
              <div>
                <span className="text-muted-foreground">Silver Valid:</span>{' '}
                <strong className="font-mono tabular-nums">
                  {formatInteger(overview.validRows24h)}
                </strong>
              </div>
              <div>
                <span className="text-muted-foreground">Pre-VEE Quarantined:</span>{' '}
                <strong className="font-mono tabular-nums">
                  {formatInteger(overview.quarantinedRows24h)}
                </strong>
              </div>
              <div>
                <span className="text-muted-foreground">Idempotent Duplicates:</span>{' '}
                <strong className="font-mono tabular-nums">
                  {formatInteger(overview.duplicateRows24h)}
                </strong>
              </div>
            </CardContent>
          </Card>
        </>
      ) : null}

      <section aria-label="Live Integration Pipelines" className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 className="text-base font-semibold text-foreground">
            Live Integration Pipeline Topology
          </h2>
          <span className="text-xs text-muted-foreground">
            Read-only GitOps-defined DAG · click any stage to drill in
          </span>
        </div>

        <ApiProblemBanner
          problem={pipelinesQuery.problem}
          onRetry={() => void pipelinesQuery.refetch()}
          titlePrefix="Pipeline Topology Failed"
        />

        {pipelinesQuery.isLoading ? (
          <div className="space-y-3">
            <Skeleton className="h-32 rounded-xl" />
            <Skeleton className="h-32 rounded-xl" />
          </div>
        ) : (
          <div className="space-y-4">
            {(pipelinesQuery.data ?? []).map((pipeline) => (
              <VisualPipelineCard
                key={pipeline.pipelineId}
                pipeline={pipeline}
                onNavigate={onNavigate}
              />
            ))}
          </div>
        )}
      </section>
    </div>
  );
}
