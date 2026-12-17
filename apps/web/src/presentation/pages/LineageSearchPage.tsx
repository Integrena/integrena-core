import {
  Alert,
  AlertDescription,
  AlertTitle,
  Badge,
  Button,
  Card,
  CardContent,
  CopyableIdPill,
  DataTable,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatUtcTimestamp,
  FormSection,
  Input,
  LineageTree,
  type LineageTreeNode,
  PageHeader,
  Skeleton,
  StatCard,
  StatusBadge,
  StatusTone,
  TraceEventTimeline,
  type TraceEventTimelineItem,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import {
  AlertCircle,
  AlertTriangle,
  ArrowUpRight,
  CheckCircle2,
  FileCode2,
  FileSearch,
  GitBranch,
  Info,
  Package,
  RefreshCw,
  RotateCcw,
  Search,
  Send,
} from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import { useLineageSearch, useOperatorSession } from '../../application';
import {
  canOperateCockpit,
  DiagnosisSeverity,
  KnownDataEntityKey,
  type LineageBatchSummary,
  type LineageDeliverySummary,
  ReplayStage,
  ReplayTargetType,
  PlatformCapability,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatInteger,
  formatLayerLabel,
  formatRecordValueNode,
  mapOpsStatusTone,
  RawSnippetSheet,
  type RawSnippetTarget,
  ReadOnlyFieldGrid,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';

export interface LineageSearchPageProps {
  readonly initialQuery?: string;
  readonly onQueryChange?: (nextQuery: string) => void;
  readonly onOpenJob: (jobId: string) => void;
  readonly onNavigate?: CockpitNavigateFn;
}

function DiagnosisIcon({ severity }: { readonly severity: string }): React.JSX.Element {
  switch (severity) {
    case DiagnosisSeverity.ERROR:
      return <AlertCircle aria-hidden="true" className="h-4 w-4" />;
    case DiagnosisSeverity.WARNING:
      return <AlertTriangle aria-hidden="true" className="h-4 w-4" />;
    case DiagnosisSeverity.HEALTHY:
      return <CheckCircle2 aria-hidden="true" className="h-4 w-4" />;
    default:
      return <Info aria-hidden="true" className="h-4 w-4" />;
  }
}

function diagnosisBoxClasses(severity: string): string {
  switch (severity) {
    case DiagnosisSeverity.ERROR:
      return 'border-status-critical-border bg-status-critical-bg text-status-critical-fg';
    case DiagnosisSeverity.WARNING:
      return 'border-status-warning-border bg-status-warning-bg text-status-warning-fg';
    case DiagnosisSeverity.HEALTHY:
      return 'border-status-healthy-border bg-status-healthy-bg text-status-healthy-fg';
    default:
      return 'border-status-replay-border bg-status-replay-bg text-status-replay-fg';
  }
}

export function LineageSearchPage({
  initialQuery = '',
  onQueryChange,
  onOpenJob,
  onNavigate,
}: LineageSearchPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);

  const [inputValue, setInputValue] = useState(initialQuery);
  const [submittedQuery, setSubmittedQuery] = useState(initialQuery);
  const [snippetTarget, setSnippetTarget] = useState<RawSnippetTarget | null>(null);
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  useEffect(() => {
    setInputValue(initialQuery);
    setSubmittedQuery(initialQuery);
  }, [initialQuery]);

  const lineageQuery = useLineageSearch(submittedQuery);

  const handleSubmit = (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const clean = inputValue.trim();
    setSubmittedQuery(clean);
    onQueryChange?.(clean);
  };

  const result = lineageQuery.data;

  const verifiedCorrelationId = useMemo<string | null>(() => {
    if (!result) {
      return null;
    }
    for (const trace of result.traces) {
      if (trace.correlationId) {
        return trace.correlationId;
      }
    }
    return null;
  }, [result]);

  const primaryTraceId = result?.traces[0]?.traceId ?? null;

  const traceTimelineItems = useMemo<readonly TraceEventTimelineItem[]>(() => {
    if (!result) {
      return [];
    }
    return result.traces.map((trace) => ({
      id: trace.traceId,
      label: trace.status,
      actor: formatLayerLabel(trace.primaryLayer),
      timestamp: trace.createdAt ? formatLocalTimestamp(trace.createdAt) : '—',
      timestampTitle: trace.createdAt ? formatUtcTimestamp(trace.createdAt) : undefined,
      badgeText: trace.primaryLayer,
      tone: mapOpsStatusTone(trace.status),
      metadataChips: [
        { key: 'trace', value: trace.traceId },
        ...(trace.correlationId ? [{ key: 'correlation', value: trace.correlationId }] : []),
        ...(trace.parentTraceId ? [{ key: 'parent', value: trace.parentTraceId }] : []),
        ...(trace.replayCount > 0 ? [{ key: 'replays', value: String(trace.replayCount) }] : []),
      ],
    }));
  }, [result]);

  const replayTreeNodes = useMemo<readonly LineageTreeNode[]>(() => {
    if (!result) {
      return [];
    }
    const hasHierarchy = result.traces.some(
      (t) => t.parentTraceId !== null || t.originalTraceId !== null || t.replayCount > 0,
    );
    if (!hasHierarchy) {
      return [];
    }
    return result.traces.map((trace) => ({
      id: trace.traceId,
      parentId: trace.parentTraceId,
      title: trace.traceId,
      subtitle: formatLayerLabel(trace.primaryLayer),
      statusLabel: trace.status,
      statusTone: mapOpsStatusTone(trace.status),
      replayCount: trace.replayCount > 0 ? trace.replayCount : undefined,
      timestamp: trace.createdAt ? formatLocalTimestamp(trace.createdAt) : undefined,
    }));
  }, [result]);

  const batchColumns = useMemo<ColumnDef<LineageBatchSummary>[]>(
    () => [
      {
        accessorKey: 'id',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Batch ID" />,
        cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={22} />,
      },
      {
        accessorKey: 'hesVendor',
        header: 'HES Vendor',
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
        header: 'Raw / Valid / Quarantined',
        meta: { cellClassName: 'font-mono text-xs tabular-nums' },
        cell: ({ row }) => (
          <span>
            {formatInteger(row.original.rawRowCount)} / {formatInteger(row.original.validRowCount)}{' '}
            /{' '}
            <strong
              className={
                row.original.quarantinedRowCount > 0
                  ? 'text-status-warning-fg'
                  : 'text-foreground'
              }
            >
              {formatInteger(row.original.quarantinedRowCount)}
            </strong>
          </span>
        ),
      },
      {
        accessorKey: 'bronzeSha256',
        header: 'Payload SHA-256',
        cell: ({ row }) => (
          <CopyableIdPill value={row.original.bronzeSha256} truncateLength={14} />
        ),
      },
      {
        id: 'actions',
        header: () => <span className="sr-only">Actions</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => {
          const batch = row.original;
          return (
            <div className="inline-flex flex-wrap items-center justify-end gap-1.5">
              {onNavigate && batch.quarantinedRowCount > 0 ? (
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() => onNavigate({ to: '/quarantine', batchId: batch.id })}
                  className="gap-1"
                >
                  <span>Quarantine</span>
                  <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
                </Button>
              ) : null}
              <Button
                type="button"
                variant="outline"
                size="xs"
                onClick={() =>
                  setSnippetTarget({
                    batchId: batch.id,
                    label: `Raw payload for ${batch.id}`,
                  })
                }
                className="gap-1"
              >
                <FileCode2 aria-hidden="true" className="h-3 w-3" />
                <span>Raw Snippet</span>
              </Button>
              <Button
                type="button"
                variant="outline"
                size="xs"
                disabled={!canOperate}
                title={
                  !canOperate
                    ? `Requires ${PlatformCapability.OPS_OPERATOR} capability`
                    : undefined
                }
                onClick={() =>
                  setReplaySeed({
                    targetId: batch.id,
                    targetType: ReplayTargetType.BATCH,
                    targetStage:
                      batch.quarantinedRowCount > 0
                        ? ReplayStage.STAGE_2_QUARANTINE
                        : ReplayStage.STAGE_1_BRONZE_RAW,
                    correlationId: verifiedCorrelationId,
                    originalTraceId: primaryTraceId,
                  })
                }
                className="gap-1"
              >
                <RotateCcw aria-hidden="true" className="h-3 w-3" />
                <span>Surgical Replay</span>
              </Button>
            </div>
          );
        },
      },
    ],
    [canOperate, onNavigate, primaryTraceId, verifiedCorrelationId],
  );

  const deliveryColumns = useMemo<ColumnDef<LineageDeliverySummary>[]>(
    () => [
      {
        accessorKey: 'id',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Delivery ID" />,
        cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={20} />,
      },
      {
        accessorKey: 'targetSystem',
        header: 'Target / Transport',
        cell: ({ row }) => (
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="font-mono text-xs font-medium">{row.original.targetSystem}</span>
            <Badge variant="outline" className="font-mono text-xs">
              {row.original.transport}
            </Badge>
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
        accessorKey: 'httpStatusCode',
        header: 'HTTP',
        meta: { cellClassName: 'font-mono text-xs tabular-nums' },
        cell: ({ row }) => row.original.httpStatusCode ?? '—',
      },
      {
        id: 'ackOrError',
        header: 'ACK / Error',
        cell: ({ row }) =>
          row.original.externalAckId ? (
            <CopyableIdPill value={row.original.externalAckId} prefixLabel="ACK" />
          ) : row.original.errorCode ? (
            <span className="font-mono text-xs font-semibold text-status-critical-fg">
              {row.original.errorCode}
            </span>
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          ),
      },
      {
        id: 'action',
        header: () => <span className="sr-only">Action</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="outline"
            size="xs"
            disabled={!canOperate}
            title={
              !canOperate ? `Requires ${PlatformCapability.OPS_OPERATOR} capability` : undefined
            }
            onClick={() =>
              setReplaySeed({
                targetId: row.original.id,
                targetType: ReplayTargetType.RECORD,
                targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
                correlationId: verifiedCorrelationId,
                originalTraceId: primaryTraceId,
              })
            }
            className="gap-1"
          >
            <RotateCcw aria-hidden="true" className="h-3 w-3" />
            <span>Replay Egress</span>
          </Button>
        ),
      },
    ],
    [canOperate, primaryTraceId, verifiedCorrelationId],
  );

  const extractionJobId = result?.extractionJobId ?? null;
  const totalQuarantined =
    result?.batches.reduce((acc, b) => acc + b.quarantinedRowCount, 0) ?? 0;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Lineage"
        actions={
          submittedQuery.trim().length > 0 ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={lineageQuery.isFetching}
              onClick={() => void lineageQuery.refetch()}
              className="gap-1.5"
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${lineageQuery.isFetching ? 'animate-spin' : ''}`}
              />
              <span>Refresh</span>
            </Button>
          ) : undefined
        }
      />

      <form
        onSubmit={handleSubmit}
        className="flex flex-col gap-2 rounded-lg border border-border bg-card p-3 shadow-2xs focus-within:ring-2 focus-within:ring-ring sm:flex-row sm:items-center"
      >
        <div className="relative flex-1">
          <Search
            aria-hidden="true"
            className="pointer-events-none absolute top-1/2 left-3 h-4 w-4 -translate-y-1/2 text-muted-foreground"
          />
          <Input
            aria-label="Search lineage identifier"
            className="border-0 bg-transparent pl-9 font-mono text-sm shadow-none focus-visible:ring-0"
            placeholder="Enter Meter Serial (M-100), Batch ID (ig_bat_...), Correlation ID, or Event ID…"
            value={inputValue}
            onChange={(event) => setInputValue(event.target.value)}
          />
        </div>
        <Button type="submit" size="sm" disabled={!inputValue.trim()} className="shrink-0">
          Search Lineage
        </Button>
      </form>

      <ApiProblemBanner
        problem={lineageQuery.problem}
        onRetry={() => void lineageQuery.refetch()}
        titlePrefix="Lineage Lookup Failed"
      />

      {submittedQuery.trim().length === 0 ? (
        <Card className="rounded-lg border-dashed">
          <CardContent className="flex flex-col items-center gap-3 py-14 text-center">
            <div className="flex h-11 w-11 items-center justify-center rounded-lg bg-muted text-muted-foreground">
              <FileSearch aria-hidden="true" className="h-5 w-5" />
            </div>
            <p className="max-w-lg text-sm text-muted-foreground">
              Enter a utility identifier above (or press{' '}
              <kbd className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-xs text-foreground">
                Cmd+K
              </kbd>
              ) to inspect end-to-end record lineage across ingestion, validation, quarantine, and outbound delivery.
            </p>
          </CardContent>
        </Card>
      ) : lineageQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-24 rounded-lg" />
          <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
            {Array.from({ length: 4 }, (_, idx) => (
              <Skeleton key={idx} className="h-20 rounded-lg" />
            ))}
          </div>
          <Skeleton className="h-44 rounded-lg" />
        </div>
      ) : result ? (
        <div className="space-y-6">
          {/* Plain-English Diagnosis Banner */}
          <Alert className={`rounded-lg ${diagnosisBoxClasses(result.diagnosis.severity)}`}>
            <DiagnosisIcon severity={result.diagnosis.severity} />
            <AlertTitle className="flex flex-wrap items-center justify-between gap-2 font-semibold">
              <span>{result.diagnosis.headline}</span>
              <StatusBadge
                label={result.diagnosis.severity}
                tone={mapOpsStatusTone(result.diagnosis.severity)}
              />
            </AlertTitle>
            <AlertDescription className="mt-1.5 text-sm">
              {result.diagnosis.remediationHint}
            </AlertDescription>
          </Alert>

          {/* 4-Stage Summary KPI Strip */}
          <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <StatCard
              title="Linked AMI Batches"
              value={formatInteger(result.batches.length)}
              icon={<Package aria-hidden="true" />}
            />
            <StatCard
              title="Quarantined Rows"
              value={formatInteger(totalQuarantined)}
              tone={totalQuarantined > 0 ? 'warning' : 'healthy'}
              icon={<AlertTriangle aria-hidden="true" />}
            />
            <StatCard
              title="Outbound Deliveries"
              value={formatInteger(result.deliveries.length)}
              icon={<Send aria-hidden="true" />}
            />
            <StatCard
              title="Trace Events"
              value={formatInteger(result.traces.length)}
              icon={<GitBranch aria-hidden="true" />}
            />
          </div>

          {result.meterAsset ? (
            <FormSection
              title="Meter Asset & Grid Hierarchy"
              actions={
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  disabled={!canOperate}
                  title={
                    !canOperate
                      ? `Requires ${PlatformCapability.OPS_OPERATOR} capability`
                      : 'Stage 0 single-meter source refetch'
                  }
                  onClick={() => {
                    const meter = result.meterAsset;
                    if (!meter) return;
                    setReplaySeed({
                      targetId: meter.meterSerial,
                      targetType: ReplayTargetType.METER,
                      targetStage: ReplayStage.STAGE_0_SOURCE_REFETCH,
                      correlationId: verifiedCorrelationId,
                      originalTraceId: primaryTraceId,
                    });
                  }}
                  className="gap-1.5"
                >
                  <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                  <span>Refetch Meter</span>
                </Button>
              }
            >
              <ReadOnlyFieldGrid
                items={[
                  {
                    key: 'meterSerial',
                    label: 'Meter Serial',
                    value: <CopyableIdPill value={result.meterAsset.meterSerial} />,
                  },
                  {
                    key: 'hesVendor',
                    label: 'HES Vendor / Endpoint',
                    value: result.meterAsset.hesVendor ? (
                      <span className="font-mono text-xs">
                        {result.meterAsset.hesVendor}
                        {result.meterAsset.hesEndpointKey
                          ? ` (${result.meterAsset.hesEndpointKey})`
                          : ''}
                      </span>
                    ) : (
                      <span className="text-xs text-muted-foreground">Not bound</span>
                    ),
                  },
                  {
                    key: 'status',
                    label: 'Asset Status',
                    value: formatRecordValueNode(result.meterAsset.status),
                  },
                  {
                    key: 'servicePoint',
                    label: 'Service Point',
                    value: formatRecordValueNode(result.meterAsset.servicePointId),
                  },
                  {
                    key: 'transformer',
                    label: 'Transformer',
                    value: formatRecordValueNode(result.meterAsset.transformerId),
                  },
                  {
                    key: 'feeder',
                    label: 'Feeder',
                    value: formatRecordValueNode(result.meterAsset.feederId),
                  },
                ]}
              />
            </FormSection>
          ) : null}

          {extractionJobId ||
          result.meterEventIds.length > 0 ||
          result.serviceOrderId ||
          result.workOrderId ? (
            <FormSection
              title="Correlated Orchestration & Orders"
            >
              <div className="flex flex-wrap items-center gap-3 text-xs">
                {extractionJobId ? (
                  <div className="flex items-center gap-2 rounded-lg border border-border bg-muted/40 px-3 py-1.5">
                    <span className="text-muted-foreground">Extraction Job:</span>
                    <CopyableIdPill value={extractionJobId} />
                    {result.extractionJobStatus ? (
                      <StatusBadge
                        label={result.extractionJobStatus}
                        tone={mapOpsStatusTone(result.extractionJobStatus)}
                      />
                    ) : null}
                    <Button
                      type="button"
                      variant="ghost"
                      size="xs"
                      onClick={() => onOpenJob(extractionJobId)}
                      className="h-6 gap-1 px-2"
                    >
                      <span>Open</span>
                      <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
                    </Button>
                  </div>
                ) : null}
                {result.serviceOrderId ? (
                  <CopyableIdPill value={result.serviceOrderId} prefixLabel="Service Order" />
                ) : null}
                {result.workOrderId ? (
                  <CopyableIdPill value={result.workOrderId} prefixLabel="Work Order" />
                ) : null}
                {result.meterEventIds.map((eventId) => (
                  <div key={eventId} className="inline-flex items-center gap-1">
                    <CopyableIdPill value={eventId} prefixLabel="Meter Event" />
                    {onNavigate ? (
                      <Button
                        type="button"
                        variant="ghost"
                        size="icon-xs"
                        aria-label={`Open meter event ${eventId}`}
                        onClick={() =>
                          onNavigate({
                            to: '/explorer/$entityKey/$recordId',
                            entityKey: KnownDataEntityKey.METER_EVENTS,
                            recordId: eventId,
                          })
                        }
                      >
                        <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
                      </Button>
                    ) : null}
                  </div>
                ))}
              </div>
            </FormSection>
          ) : null}

          <FormSection
            title={`Linked Batches (${result.batches.length})`}
          >
            <DataTable
              variant="grid"
              maxHeight="none"
              columns={batchColumns}
              data={result.batches}
              getRowId={(b) => b.id}
              ariaLabel="Lineage linked AMI batches"
              emptyIcon={<Package aria-hidden="true" className="h-5 w-5" />}
              emptyTitle="No linked AMI batches found"
            />
          </FormSection>

          <FormSection
            title={`Stage 3 — Outbound Deliveries (${result.deliveries.length})`}
            actions={
              onNavigate && verifiedCorrelationId ? (
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() =>
                    onNavigate({ to: '/deliveries', correlationId: verifiedCorrelationId })
                  }
                  className="gap-1"
                >
                  <span>Open Delivery Ledger</span>
                  <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
                </Button>
              ) : undefined
            }
          >
            <DataTable
              variant="grid"
              maxHeight="none"
              columns={deliveryColumns}
              data={result.deliveries}
              getRowId={(d) => d.id}
              ariaLabel="Lineage outbound deliveries"
              emptyIcon={<Send aria-hidden="true" className="h-5 w-5" />}
              emptyTitle="No outbound deliveries linked yet"
            />
          </FormSection>

          {replayTreeNodes.length > 0 ? (
            <FormSection
              title="Replay Trace Ancestry"
            >
              <LineageTree
                nodes={replayTreeNodes}
                activeNodeId={
                  result.traces.find((t) => t.traceId === submittedQuery)?.traceId ??
                  primaryTraceId ??
                  replayTreeNodes[0]?.id ??
                  ''
                }
                onSelectNode={(traceId) => {
                  setInputValue(traceId);
                  setSubmittedQuery(traceId);
                  onQueryChange?.(traceId);
                }}
              />
            </FormSection>
          ) : null}

          {traceTimelineItems.length > 0 ? (
            <FormSection
              title={`Distributed Trace Ledger (${traceTimelineItems.length})`}
              actions={<StatusBadge label="STRACE" tone={StatusTone.REPLAY} />}
            >
              <TraceEventTimeline events={traceTimelineItems} />
            </FormSection>
          ) : null}
        </div>
      ) : null}

      <RawSnippetSheet target={snippetTarget} onClose={() => setSnippetTarget(null)} />
      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}
