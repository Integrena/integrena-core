import {
  Alert,
  AlertDescription,
  AlertTitle,
  Badge,
  Button,
  CopyableIdPill,
  DataTable,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  FormSection,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import {
  Activity,
  AlertTriangle,
  ArrowUpRight,
  CheckCircle2,
  Clock,
  Package,
  XCircle,
} from 'lucide-react';
import React, { useMemo } from 'react';
import {
  KnownDataEntityKey,
  type LineageBatchSummary,
  type LineageTraceItem,
  type WorkflowExecutionDetail,
  WorkflowExecutionStatus,
} from '../../../domain';
import type { CockpitNavigateFn } from '../navigation';
import { ReadOnlyFieldGrid } from '../ReadOnlyFieldGrid';
import { formatInteger, formatLayerLabel, mapOpsStatusTone } from '../status-mapping';
import { formatDurationCompact } from './PipelineSharedBlocks';

export interface WorkflowStageViewProps {
  readonly workflowId?: string | null;
  readonly workflowDetail?: WorkflowExecutionDetail | null;
  readonly isLoadingWorkflow?: boolean;
  readonly batches?: readonly LineageBatchSummary[];
  readonly traces?: readonly LineageTraceItem[];
  readonly showOpenBatchButton?: boolean;
  readonly onNavigate: CockpitNavigateFn;
}

function stepMarker(status: string): React.JSX.Element {
  if (status === WorkflowExecutionStatus.COMPLETED || status === 'STARTED') {
    return (
      <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-status-healthy-border bg-status-healthy-bg text-status-healthy-fg">
        <CheckCircle2 aria-hidden="true" className="h-3.5 w-3.5" />
      </span>
    );
  }
  if (
    status === WorkflowExecutionStatus.FAILED ||
    status === WorkflowExecutionStatus.TIMED_OUT ||
    status === WorkflowExecutionStatus.CANCELED ||
    status === WorkflowExecutionStatus.TERMINATED
  ) {
    return (
      <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-status-critical-border bg-status-critical-bg text-status-critical-fg">
        <XCircle aria-hidden="true" className="h-3.5 w-3.5" />
      </span>
    );
  }
  return (
    <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-status-warning-border bg-status-warning-bg text-status-warning-fg">
      <Clock aria-hidden="true" className="h-3.5 w-3.5" />
    </span>
  );
}

export function WorkflowStageView({
  workflowId,
  workflowDetail,
  isLoadingWorkflow = false,
  batches = [],
  traces = [],
  showOpenBatchButton = false,
  onNavigate,
}: WorkflowStageViewProps): React.JSX.Element {
  const effectiveWorkflowId = workflowDetail?.summary.workflowId ?? workflowId ?? null;

  const batchColumns = useMemo<ColumnDef<LineageBatchSummary>[]>(
    () => [
      {
        accessorKey: 'id',
        header: 'Batch ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.id} />,
      },
      {
        accessorKey: 'hesVendor',
        header: 'Source',
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.hesVendor}</span>,
      },
      {
        accessorKey: 'status',
        header: 'Status',
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        id: 'counts',
        header: 'Rows',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums text-muted-foreground">
            {formatInteger(row.original.validRowCount)}/{formatInteger(row.original.rawRowCount)} valid
          </span>
        ),
      },
      {
        id: 'openBatch',
        header: () => <span className="sr-only">Open</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-1"
            onClick={() =>
              onNavigate({
                to: '/explorer',
                entityKey: KnownDataEntityKey.INTERVAL_READINGS,
                batchId: row.original.id,
              })
            }
          >
            <span>Inspect Readings</span>
            <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
          </Button>
        ),
      },
    ],
    [onNavigate],
  );

  const traceColumns = useMemo<ColumnDef<LineageTraceItem>[]>(
    () => [
      {
        accessorKey: 'traceId',
        header: 'Trace ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.traceId} />,
      },
      {
        accessorKey: 'primaryLayer',
        header: 'Stage',
        cell: ({ row }) => (
          <span className="text-xs font-medium text-foreground">
            {formatLayerLabel(row.original.primaryLayer)}
          </span>
        ),
      },
      {
        accessorKey: 'status',
        header: 'Status',
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        accessorKey: 'replayCount',
        header: 'Replays',
        meta: { cellClassName: 'font-mono text-xs tabular-nums' },
        cell: ({ row }) => row.original.replayCount,
      },
      {
        id: 'openLineage',
        header: () => <span className="sr-only">Open Lineage</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-1"
            onClick={() => onNavigate({ to: '/lineage', q: row.original.traceId })}
          >
            <span>Open Lineage</span>
            <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
          </Button>
        ),
      },
    ],
    [onNavigate],
  );

  const summary = workflowDetail?.summary ?? null;
  const steps = workflowDetail?.steps ?? [];

  return (
    <div className="space-y-6">
      {summary ? (
        <div
          className={`flex flex-wrap items-center justify-between gap-3 rounded-lg border px-4 py-3 ${
            summary.status === WorkflowExecutionStatus.COMPLETED
              ? 'border-status-healthy-border bg-status-healthy-bg/60'
              : summary.status === WorkflowExecutionStatus.FAILED ||
                  summary.status === WorkflowExecutionStatus.TERMINATED ||
                  summary.status === WorkflowExecutionStatus.TIMED_OUT
                ? 'border-status-critical-border bg-status-critical-bg/60'
                : 'border-status-warning-border bg-status-warning-bg/60'
          }`}
        >
          <div className="flex items-center gap-2.5">
            {stepMarker(summary.status)}
            <div>
              <p className="text-sm font-semibold text-foreground">
                {summary.displayName ?? summary.workflowType}
              </p>
              <p className="text-xs text-muted-foreground">
                Status: {summary.status} · Duration: {formatDurationCompact(summary.executionDurationMs)} ·{' '}
                {steps.length} timeline step{steps.length === 1 ? '' : 's'}
              </p>
            </div>
          </div>

          {showOpenBatchButton && effectiveWorkflowId ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="gap-1.5 bg-background"
              onClick={() =>
                onNavigate({
                  to: '/workflows/$workflowId',
                  workflowId: effectiveWorkflowId,
                })
              }
            >
              <span>Open Batch Pipeline</span>
              <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          ) : null}
        </div>
      ) : null}

      <FormSection
        title="Workflow Execution Overview"
        actions={
          showOpenBatchButton && effectiveWorkflowId && !summary ? (
            <Button
              type="button"
              variant="outline"
              size="xs"
              className="gap-1"
              onClick={() =>
                onNavigate({
                  to: '/workflows/$workflowId',
                  workflowId: effectiveWorkflowId,
                })
              }
            >
              <span>Open Batch Pipeline</span>
              <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          ) : undefined
        }
      >
        {summary ? (
          <ReadOnlyFieldGrid
            items={[
              {
                key: 'workflowType',
                label: 'Workflow Type',
                value: <span className="font-mono text-xs font-medium">{summary.workflowType}</span>,
              },
              {
                key: 'workflowId',
                label: 'Workflow ID',
                value: <CopyableIdPill value={summary.workflowId} truncateLength={34} />,
              },
              {
                key: 'runId',
                label: 'Run ID',
                value: <CopyableIdPill value={summary.runId} truncateLength={26} />,
              },
              {
                key: 'status',
                label: 'Status',
                value: (
                  <StatusBadge label={summary.status} tone={mapOpsStatusTone(summary.status)} />
                ),
              },
              {
                key: 'taskQueue',
                label: 'Task Queue',
                value: <span className="font-mono text-xs">{summary.taskQueue}</span>,
              },
              {
                key: 'duration',
                label: 'Duration',
                value: (
                  <span className="font-mono text-xs tabular-nums">
                    {formatDurationCompact(summary.executionDurationMs)}
                  </span>
                ),
              },
              {
                key: 'started',
                label: 'Started At',
                value: summary.startTimeUtc ? (
                  <span
                    title={formatUtcTimestamp(summary.startTimeUtc)}
                    className="font-mono text-xs tabular-nums"
                  >
                    {formatLocalTimestamp(summary.startTimeUtc)}
                  </span>
                ) : (
                  <span className="text-xs text-muted-foreground">—</span>
                ),
              },
              {
                key: 'completed',
                label: 'Completed At',
                value: summary.closeTimeUtc ? (
                  <span
                    title={formatUtcTimestamp(summary.closeTimeUtc)}
                    className="font-mono text-xs tabular-nums"
                  >
                    {formatLocalTimestamp(summary.closeTimeUtc)}
                  </span>
                ) : (
                  <span className="text-xs text-muted-foreground">—</span>
                ),
              },
              {
                key: 'events',
                label: 'History Events',
                value: (
                  <span className="font-mono text-xs tabular-nums">
                    {formatInteger(workflowDetail?.totalHistoryLength ?? summary.historyLength)}
                  </span>
                ),
              },
            ]}
          />
        ) : effectiveWorkflowId ? (
          <ReadOnlyFieldGrid
            items={[
              {
                key: 'workflowId',
                label: 'Workflow ID',
                value: <CopyableIdPill value={effectiveWorkflowId} truncateLength={36} />,
              },
              {
                key: 'status',
                label: 'Execution Status',
                value: isLoadingWorkflow ? (
                  <span className="text-xs text-muted-foreground">Loading Temporal execution…</span>
                ) : (
                  <span className="text-xs text-muted-foreground">
                    Click “Open Batch Pipeline” to inspect the Temporal run
                  </span>
                ),
              },
            ]}
          />
        ) : (
          <p className="text-xs text-muted-foreground">
            No Temporal workflow execution is linked to this record.
          </p>
        )}
      </FormSection>

      {workflowDetail?.historyTruncated ? (
        <Alert>
          <AlertTriangle aria-hidden="true" className="h-4 w-4" />
          <AlertTitle>Bounded History Window</AlertTitle>
          <AlertDescription>
            Showing {steps.length} steps from {workflowDetail.totalHistoryLength} events.
          </AlertDescription>
        </Alert>
      ) : null}

      {steps.length > 0 ? (
        <FormSection title={`Execution Timeline (${steps.length})`}>
          <ol className="relative space-y-0">
            {steps.map((step, index) => {
              const isLast = index === steps.length - 1;
              return (
                <li
                  key={`${step.eventId}-${step.name}-${step.status}`}
                  className="relative flex gap-3 pb-4 last:pb-0"
                >
                  {!isLast ? (
                    <span
                      aria-hidden="true"
                      className="absolute bottom-0 left-3 top-6 w-px bg-border"
                    />
                  ) : null}
                  <div className="relative z-10 mt-0.5">{stepMarker(step.status)}</div>
                  <div className="min-w-0 flex-1 rounded-lg border border-border/80 bg-card p-3">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="font-mono text-xs font-semibold text-foreground">
                          {step.name}
                        </span>
                        <Badge variant="outline" className="text-xs">
                          {step.stepKind}
                        </Badge>
                        <StatusBadge
                          label={step.status}
                          tone={mapOpsStatusTone(step.status)}
                        />
                        {step.attempt > 1 ? (
                          <Badge variant="outline" className="text-xs">
                            Attempt #{step.attempt}
                          </Badge>
                        ) : null}
                      </div>
                      {step.durationMs !== null ? (
                        <span className="font-mono text-xs tabular-nums text-muted-foreground">
                          {formatDurationCompact(step.durationMs)}
                        </span>
                      ) : null}
                    </div>

                    {step.timestampUtc ? (
                      <p
                        title={formatUtcTimestamp(step.timestampUtc)}
                        className="mt-1 font-mono text-xs tabular-nums text-muted-foreground"
                      >
                        {formatLocalTimestamp(step.timestampUtc)} (
                        {formatRelativeTime(step.timestampUtc)}) · Event #{step.eventId}
                      </p>
                    ) : null}

                    {step.errorMessage ? (
                      <p className="mt-2 rounded-md border border-status-critical-border bg-status-critical-bg px-2.5 py-1.5 font-mono text-xs text-status-critical-fg">
                        {step.errorMessage}
                      </p>
                    ) : null}
                  </div>
                </li>
              );
            })}
          </ol>
        </FormSection>
      ) : null}

      {batches.length > 0 ? (
        <FormSection title={`Linked AMI Batches (${batches.length})`}>
          <DataTable
            variant="grid"
            maxHeight="none"
            columns={batchColumns}
            data={batches}
            getRowId={(b) => b.id}
            ariaLabel="Record linked batches"
            emptyIcon={<Package aria-hidden="true" className="h-5 w-5" />}
            emptyTitle="No linked batches"
          />
        </FormSection>
      ) : null}

      {traces.length > 0 ? (
        <FormSection title={`Execution Traces (${traces.length})`}>
          <DataTable
            variant="grid"
            maxHeight="none"
            columns={traceColumns}
            data={traces}
            getRowId={(t) => t.traceId}
            ariaLabel="Record execution traces"
            emptyIcon={<Activity aria-hidden="true" className="h-5 w-5" />}
            emptyTitle="No traces recorded"
          />
        </FormSection>
      ) : null}
    </div>
  );
}
