import {
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  CopyableIdPill,
  DataTable,
  formatUtcTimestamp,
  PageHeader,
  Skeleton,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { FileCode2, Layers, RefreshCw, RotateCcw } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useExtractionDetail,
  useOperatorSession,
  useReplayExtractionSlice,
} from '../../application';
import {
  canExecuteSurgicalReplay,
  ExtractionJobStatus,
  type ExtractionSlice,
  ExtractionSliceStatus,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  formatInteger,
  formatRecordValueNode,
  mapOpsStatusTone,
  RawSnippetSheet,
  type RawSnippetTarget,
  ReadOnlyFieldGrid,
} from '../shared';

export interface ExtractionDetailPageProps {
  readonly jobId: string;
  readonly onBack: () => void;
}

export function ExtractionDetailPage({
  jobId,
  onBack,
}: ExtractionDetailPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canReplay = canExecuteSurgicalReplay(capabilities);

  const detailQuery = useExtractionDetail(jobId);
  const replaySliceMutation = useReplayExtractionSlice();
  const resetReplaySlice = replaySliceMutation.reset;

  const [replayTarget, setReplayTarget] = useState<ExtractionSlice | null>(null);
  const [snippetTarget, setSnippetTarget] = useState<RawSnippetTarget | null>(null);

  const columns = useMemo<readonly ColumnDef<ExtractionSlice, unknown>[]>(
    () => [
      {
        accessorKey: 'id',
        header: 'Slice ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={18} />,
      },
      {
        accessorKey: 'hesVendor',
        header: 'HES Vendor / Endpoint',
        cell: ({ row }) => (
          <div className="space-y-0.5">
            <div className="font-mono text-xs font-medium">{row.original.hesVendor}</div>
            <div className="font-mono text-[11px] text-muted-foreground">
              {row.original.hesEndpointKey}
            </div>
          </div>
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
        accessorKey: 'meterCount',
        header: 'Meters',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums">
            {formatInteger(row.original.meterCount)}
          </span>
        ),
      },
      {
        accessorKey: 'batchManifestId',
        header: 'Batch Manifest',
        cell: ({ row }) => {
          const batchId = row.original.batchManifestId;
          if (!batchId) {
            return <span className="text-xs text-muted-foreground">—</span>;
          }
          return (
            <div className="flex items-center gap-1.5">
              <CopyableIdPill value={batchId} truncateLength={16} />
              <Button
                type="button"
                variant="ghost"
                size="icon"
                aria-label={`Inspect Bronze snippet for ${batchId}`}
                onClick={() =>
                  setSnippetTarget({
                    batchId,
                    label: `Bronze payload for slice ${row.original.id}`,
                  })
                }
                className="h-7 w-7"
              >
                <FileCode2 aria-hidden="true" className="h-3.5 w-3.5" />
              </Button>
            </div>
          );
        },
      },
      {
        accessorKey: 'lastErrorCode',
        header: 'Last Error',
        cell: ({ row }) =>
          row.original.lastErrorCode ? (
            <div className="max-w-xs space-y-0.5">
              <span className="font-mono text-xs font-semibold text-status-critical-fg">
                {row.original.lastErrorCode}
              </span>
              {row.original.lastErrorDetail ? (
                <p
                  title={row.original.lastErrorDetail}
                  className="truncate text-[11px] text-muted-foreground"
                >
                  {row.original.lastErrorDetail}
                </p>
              ) : null}
            </div>
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          ),
      },
      {
        id: 'actions',
        header: 'Stage 0 Replay',
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => {
          const isImmutable =
            row.original.status === ExtractionSliceStatus.DELIVERED ||
            row.original.status === ExtractionSliceStatus.PENDING ||
            row.original.status === ExtractionSliceStatus.DISPATCHED;
          return (
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={!canReplay || isImmutable}
              title={
                !canReplay
                  ? 'Requires ops:replay_admin capability'
                  : isImmutable
                    ? 'Delivered or in-flight slices cannot be replayed'
                    : 'Re-pull this HES slice with audit reason'
              }
              onClick={() => {
                resetReplaySlice();
                setReplayTarget(row.original);
              }}
              className="h-7 gap-1.5 text-xs"
            >
              <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Replay Slice</span>
            </Button>
          );
        },
      },
    ],
    [canReplay, resetReplaySlice],
  );

  const detail = detailQuery.data;
  const isRunning = detail?.job.status === ExtractionJobStatus.RUNNING;
  const replayProblem =
    replaySliceMutation.data && !replaySliceMutation.data.ok
      ? replaySliceMutation.data.error
      : null;

  return (
    <div className="space-y-6">
      <PageHeader
        title={`Extraction Job ${jobId}`}
        description={
          isRunning
            ? 'Live Temporal workflow slice progress (auto-refreshing every 5s) and audited Stage 0 HES slice replay.'
            : 'Temporal workflow slice ledger and audited Stage 0 HES slice replay.'
        }
        backButton={{ label: 'Back to Extraction Jobs', onClick: onBack }}
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={detailQuery.isFetching}
            onClick={() => void detailQuery.refetch()}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${detailQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem}
        onRetry={() => void detailQuery.refetch()}
        titlePrefix="Extraction Detail Failed"
      />

      {detailQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-36 rounded-xl" />
          <Skeleton className="h-64 rounded-xl" />
        </div>
      ) : detail ? (
        <>
          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-base">Job Metadata</CardTitle>
            </CardHeader>
            <CardContent>
              <ReadOnlyFieldGrid
                items={[
                  { key: 'id', label: 'Job ID', value: formatRecordValueNode(detail.job.id) },
                  {
                    key: 'status',
                    label: 'Status',
                    value: formatRecordValueNode(detail.job.status),
                  },
                  {
                    key: 'requestedBy',
                    label: 'Requested By System',
                    value: formatRecordValueNode(detail.job.requestedBySystem),
                  },
                  {
                    key: 'correlationId',
                    label: 'Correlation ID',
                    value: <CopyableIdPill value={detail.job.correlationId} truncateLength={24} />,
                  },
                  {
                    key: 'workflowId',
                    label: 'Temporal Workflow ID',
                    value: (
                      <CopyableIdPill value={detail.job.temporalWorkflowId} truncateLength={24} />
                    ),
                  },
                  {
                    key: 'window',
                    label: 'Extraction Window (UTC)',
                    value: (
                      <span className="font-mono text-xs tabular-nums">
                        {formatUtcTimestamp(detail.job.rangeStartUtc)} →{' '}
                        {formatUtcTimestamp(detail.job.rangeEndUtc)}
                      </span>
                    ),
                  },
                ]}
              />
            </CardContent>
          </Card>

          {detail.liveProgress ? (
            <Card>
              <CardHeader className="flex flex-row items-center justify-between pb-2">
                <CardTitle className="text-sm font-semibold">
                  Live Temporal Workflow Progress
                </CardTitle>
                <StatusBadge label="LIVE @workflow.query" tone={StatusTone.REPLAY} />
              </CardHeader>
              <CardContent className="grid grid-cols-2 gap-3 text-xs sm:grid-cols-5">
                <div className="rounded-md border border-border bg-muted/30 p-2.5">
                  <div className="text-muted-foreground">Total Slices</div>
                  <div className="font-mono text-base font-semibold tabular-nums">
                    {formatInteger(detail.liveProgress.totalSlices)}
                  </div>
                </div>
                <div className="rounded-md border border-border bg-muted/30 p-2.5">
                  <div className="text-muted-foreground">Dispatched</div>
                  <div className="font-mono text-base font-semibold tabular-nums">
                    {formatInteger(detail.liveProgress.dispatchedSlices)}
                  </div>
                </div>
                <div className="rounded-md border border-border bg-muted/30 p-2.5">
                  <div className="text-muted-foreground">Completed</div>
                  <div className="font-mono text-base font-semibold tabular-nums text-status-healthy-fg">
                    {formatInteger(detail.liveProgress.completedSlices)}
                  </div>
                </div>
                <div className="rounded-md border border-border bg-muted/30 p-2.5">
                  <div className="text-muted-foreground">Failed</div>
                  <div className="font-mono text-base font-semibold tabular-nums text-status-critical-fg">
                    {formatInteger(detail.liveProgress.failedSlices)}
                  </div>
                </div>
                <div className="rounded-md border border-border bg-muted/30 p-2.5">
                  <div className="text-muted-foreground">Timed Out</div>
                  <div className="font-mono text-base font-semibold tabular-nums text-status-warning-fg">
                    {formatInteger(detail.liveProgress.timedOutSlices)}
                  </div>
                </div>
              </CardContent>
            </Card>
          ) : null}

          <DataTable
            ariaLabel="Extraction slices"
            data={detail.slices}
            columns={columns}
            getRowId={(row) => row.id}
            emptyIcon={<Layers aria-hidden="true" className="h-6 w-6" />}
            emptyTitle="No slices recorded for this job"
          />
        </>
      ) : null}

      <AuditedActionDialog
        open={replayTarget !== null}
        onOpenChange={(open) => (!open ? setReplayTarget(null) : undefined)}
        title="Replay HES Extraction Slice (Stage 0)"
        description="Triggers a durable Temporal child workflow to re-pull interval reads from the HES endpoint for this slice."
        targetLabel="Extraction Slice"
        targetId={replayTarget?.id ?? ''}
        confirmLabel="Queue Audited Slice Replay"
        isPending={replaySliceMutation.isPending}
        problem={replayProblem}
        onConfirm={async ({ reason }) => {
          if (!replayTarget) {
            return false;
          }
          const result = await replaySliceMutation.mutateAsync({
            jobId,
            sliceId: replayTarget.id,
            reason,
          });
          return result.ok;
        }}
      />

      <RawSnippetSheet target={snippetTarget} onClose={() => setSnippetTarget(null)} />
    </div>
  );
}
