import {
  Alert,
  AlertDescription,
  AlertTitle,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  CopyableIdPill,
  formatUtcTimestamp,
  Input,
  LineageTree,
  type LineageTreeNode,
  PageHeader,
  Skeleton,
  StatusBadge,
  StatusTone,
  TraceEventTimeline,
  type TraceEventTimelineItem,
} from '@integrena/ui';
import {
  AlertCircle,
  AlertTriangle,
  ArrowUpRight,
  CheckCircle2,
  FileCode2,
  Info,
  RotateCcw,
  Search,
} from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import { useLineageSearch, useOperatorSession } from '../../application';
import {
  canOperateCockpit,
  DiagnosisSeverity,
  ReplayStage,
  ReplayTargetType,
  UtilityCapability,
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
  SurgicalReplaySheet,
  type SurgicalReplaySeed,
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
  const [replaySeed, setReplaySeed] = useState<SurgicalReplaySeed | null>(null);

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

  // Resolve verified correlation ID from matched trace metadata (never pass raw query string)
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
      timestamp: trace.createdAt ? formatUtcTimestamp(trace.createdAt) : '—',
      timestampTitle: trace.createdAt ?? undefined,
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
      timestamp: trace.createdAt ? formatUtcTimestamp(trace.createdAt) : undefined,
    }));
  }, [result]);

  const extractionJobId = result?.extractionJobId ?? null;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Global Lineage & Support Diagnosis"
        description="Sub-2-second cross-stage lookup by Meter Serial, Batch ID, Correlation ID, External ACK, Service Order, or Work Order."
      />

      <Card>
        <CardContent className="p-4">
          <form onSubmit={handleSubmit} className="flex flex-col gap-2 sm:flex-row">
            <div className="relative flex-1">
              <Search
                aria-hidden="true"
                className="pointer-events-none absolute top-1/2 left-3 h-4 w-4 -translate-y-1/2 text-muted-foreground"
              />
              <Input
                aria-label="Search lineage identifier"
                className="pl-9 font-mono text-sm"
                placeholder="Enter Meter Serial (M-100), Batch ID (ig_bat_...), Correlation ID, or Outage ID..."
                value={inputValue}
                onChange={(event) => setInputValue(event.target.value)}
              />
            </div>
            <Button type="submit" disabled={!inputValue.trim()}>
              Search Lineage
            </Button>
          </form>
        </CardContent>
      </Card>

      <ApiProblemBanner
        problem={lineageQuery.problem}
        onRetry={() => void lineageQuery.refetch()}
        titlePrefix="Lineage Lookup Failed"
      />

      {submittedQuery.trim().length === 0 ? (
        <Card>
          <CardContent className="py-12 text-center text-sm text-muted-foreground">
            Enter a utility identifier above (or press{' '}
            <kbd className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-xs">
              Cmd+K
            </kbd>
            ) to resolve the 4-stage Bronze → Silver → Quarantine → Outbound lineage waterfall.
          </CardContent>
        </Card>
      ) : lineageQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-24 rounded-xl" />
          <Skeleton className="h-44 rounded-xl" />
          <Skeleton className="h-44 rounded-xl" />
        </div>
      ) : result ? (
        <div className="space-y-5">
          {/* Unified Plain-English Diagnosis Card */}
          <Alert className={`rounded-xl ${diagnosisBoxClasses(result.diagnosis.severity)}`}>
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

          {/* Meter Asset & Grid Hierarchy */}
          {result.meterAsset ? (
            <Card>
              <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-2 pb-3">
                <CardTitle className="text-base">Meter Asset &amp; Grid Hierarchy</CardTitle>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={!canOperate}
                  title={
                    !canOperate
                      ? `Requires ${UtilityCapability.OPS_OPERATOR} capability`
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
                  className="h-7 gap-1.5 text-xs"
                >
                  <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                  <span>Refetch Meter</span>
                </Button>
              </CardHeader>
              <CardContent>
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
                      value: (
                        <span className="font-mono text-xs">
                          {result.meterAsset.hesVendor} ({result.meterAsset.hesEndpointKey})
                        </span>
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
              </CardContent>
            </Card>
          ) : null}

          {/* Extraction Job & Cross-Reference Banner */}
          {extractionJobId ||
          result.outageIds.length > 0 ||
          result.serviceOrderId ||
          result.workOrderId ? (
            <Card>
              <CardHeader className="pb-3">
                <CardTitle className="text-base">Correlated Orchestration &amp; Orders</CardTitle>
              </CardHeader>
              <CardContent className="flex flex-wrap items-center gap-4 text-xs">
                {extractionJobId ? (
                  <div className="flex items-center gap-2 rounded-lg border border-border bg-muted/40 px-3 py-2">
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
                      size="sm"
                      onClick={() => onOpenJob(extractionJobId)}
                      className="h-6 gap-1 px-2 text-xs"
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
                {result.outageIds.map((outageId) => (
                  <CopyableIdPill key={outageId} value={outageId} prefixLabel="Outage" />
                ))}
              </CardContent>
            </Card>
          ) : null}

          {/* Stage 1 & 2: Bronze / Silver Batches */}
          <Card>
            <CardHeader className="flex flex-row items-center justify-between pb-3">
              <CardTitle className="text-base">
                Stage 1 &amp; 2 — Bronze / Silver Batches ({result.batches.length})
              </CardTitle>
            </CardHeader>
            <CardContent className="space-y-3">
              {result.batches.length === 0 ? (
                <p className="text-sm text-muted-foreground">No linked AMI batches found.</p>
              ) : (
                result.batches.map((batch) => (
                  <div
                    key={batch.id}
                    className="flex flex-col gap-3 rounded-lg border border-border bg-muted/30 p-3 sm:flex-row sm:items-center sm:justify-between"
                  >
                    <div className="space-y-1.5">
                      <div className="flex flex-wrap items-center gap-2">
                        <CopyableIdPill value={batch.id} truncateLength={22} />
                        <StatusBadge label={batch.status} tone={mapOpsStatusTone(batch.status)} />
                        <span className="font-mono text-xs text-muted-foreground">
                          {batch.hesVendor}
                        </span>
                      </div>
                      <div className="flex flex-wrap items-center gap-4 text-xs text-muted-foreground">
                        <span>
                          Raw:{' '}
                          <strong className="font-mono text-foreground">
                            {formatInteger(batch.rawRowCount)}
                          </strong>
                        </span>
                        <span>
                          Valid:{' '}
                          <strong className="font-mono text-foreground">
                            {formatInteger(batch.validRowCount)}
                          </strong>
                        </span>
                        <span>
                          Quarantined:{' '}
                          <strong
                            className={`font-mono ${
                              batch.quarantinedRowCount > 0
                                ? 'text-status-warning-fg'
                                : 'text-foreground'
                            }`}
                          >
                            {formatInteger(batch.quarantinedRowCount)}
                          </strong>
                        </span>
                        <CopyableIdPill
                          value={batch.bronzeSha256}
                          prefixLabel="SHA-256"
                          truncateLength={14}
                        />
                      </div>
                    </div>
                    <div className="flex flex-wrap items-center gap-2">
                      {onNavigate && batch.quarantinedRowCount > 0 ? (
                        <Button
                          type="button"
                          variant="ghost"
                          size="sm"
                          onClick={() => onNavigate({ to: '/quarantine', batchId: batch.id })}
                          className="h-8 gap-1 text-xs"
                        >
                          <span>Quarantine</span>
                          <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
                        </Button>
                      ) : null}
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        onClick={() =>
                          setSnippetTarget({
                            batchId: batch.id,
                            label: `Immutable Bronze payload for ${batch.id}`,
                          })
                        }
                        className="h-8 gap-1.5 text-xs"
                      >
                        <FileCode2 aria-hidden="true" className="h-3.5 w-3.5" />
                        <span>Raw Snippet</span>
                      </Button>
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        disabled={!canOperate}
                        title={
                          !canOperate
                            ? `Requires ${UtilityCapability.OPS_OPERATOR} capability`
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
                        className="h-8 gap-1.5 text-xs"
                      >
                        <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                        <span>Surgical Replay</span>
                      </Button>
                    </div>
                  </div>
                ))
              )}
            </CardContent>
          </Card>

          {/* Stage 3: Outbound Deliveries */}
          <Card>
            <CardHeader className="flex flex-row items-center justify-between pb-3">
              <CardTitle className="text-base">
                Stage 3 — Outbound Deliveries ({result.deliveries.length})
              </CardTitle>
              {onNavigate && verifiedCorrelationId ? (
                <Button
                  type="button"
                  variant="ghost"
                  size="sm"
                  onClick={() =>
                    onNavigate({ to: '/deliveries', correlationId: verifiedCorrelationId })
                  }
                  className="h-7 gap-1 text-xs"
                >
                  <span>Open Delivery Ledger</span>
                  <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
                </Button>
              ) : null}
            </CardHeader>
            <CardContent className="space-y-3">
              {result.deliveries.length === 0 ? (
                <p className="text-sm text-muted-foreground">No outbound deliveries linked yet.</p>
              ) : (
                result.deliveries.map((dlv) => (
                  <div
                    key={dlv.id}
                    className="flex flex-col gap-3 rounded-lg border border-border bg-muted/30 p-3 sm:flex-row sm:items-center sm:justify-between"
                  >
                    <div className="space-y-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <CopyableIdPill value={dlv.id} truncateLength={22} />
                        <StatusBadge label={dlv.status} tone={mapOpsStatusTone(dlv.status)} />
                        <span className="font-mono text-xs font-medium">{dlv.targetSystem}</span>
                        <span className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[11px]">
                          {dlv.transport}
                        </span>
                      </div>
                      <div className="flex flex-wrap items-center gap-3 text-xs text-muted-foreground">
                        {dlv.httpStatusCode !== null ? (
                          <span>
                            HTTP{' '}
                            <strong className="font-mono text-foreground">
                              {dlv.httpStatusCode}
                            </strong>
                          </span>
                        ) : null}
                        {dlv.externalAckId ? (
                          <CopyableIdPill value={dlv.externalAckId} prefixLabel="ACK" />
                        ) : null}
                        {dlv.errorCode ? (
                          <span className="font-mono font-semibold text-status-critical-fg">
                            {dlv.errorCode}
                          </span>
                        ) : null}
                      </div>
                    </div>
                    <Button
                      type="button"
                      variant="outline"
                      size="sm"
                      disabled={!canOperate}
                      title={
                        !canOperate
                          ? `Requires ${UtilityCapability.OPS_OPERATOR} capability`
                          : undefined
                      }
                      onClick={() =>
                        setReplaySeed({
                          targetId: dlv.id,
                          targetType: ReplayTargetType.RECORD,
                          targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
                          correlationId: verifiedCorrelationId,
                          originalTraceId: primaryTraceId,
                        })
                      }
                      className="h-8 gap-1.5 text-xs"
                    >
                      <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>Replay Egress</span>
                    </Button>
                  </div>
                ))
              )}
            </CardContent>
          </Card>

          {/* Replay Ancestry Tree when replays exist */}
          {replayTreeNodes.length > 0 ? (
            <Card>
              <CardHeader className="pb-3">
                <CardTitle className="text-base">Replay Trace Ancestry</CardTitle>
              </CardHeader>
              <CardContent>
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
              </CardContent>
            </Card>
          ) : null}

          {/* Distributed Trace Ledger */}
          {traceTimelineItems.length > 0 ? (
            <Card>
              <CardHeader className="flex flex-row items-center justify-between pb-3">
                <CardTitle className="text-base">
                  Distributed Trace Ledger ({traceTimelineItems.length})
                </CardTitle>
                <StatusBadge label="STRACE" tone={StatusTone.REPLAY} />
              </CardHeader>
              <CardContent>
                <TraceEventTimeline events={traceTimelineItems} />
              </CardContent>
            </Card>
          ) : null}
        </div>
      ) : null}

      <RawSnippetSheet target={snippetTarget} onClose={() => setSnippetTarget(null)} />
      <SurgicalReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}
