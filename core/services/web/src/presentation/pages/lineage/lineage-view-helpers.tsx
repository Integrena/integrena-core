import {
  formatLocalTimestamp,
  formatUtcTimestamp,
  type LineageTreeNode,
  type TraceEventTimelineItem,
} from '@integrena/ui';
import { AlertCircle, AlertTriangle, CheckCircle2, Info } from 'lucide-react';
import React from 'react';
import { DiagnosisSeverity, type LineageSearchResult } from '../../../domain';
import { formatLayerLabel, mapOpsStatusTone } from '../../shared';

export function DiagnosisIcon({ severity }: { readonly severity: string }): React.JSX.Element {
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

export function diagnosisBoxClasses(severity: string): string {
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

export function buildTraceTimelineItems(
  result: LineageSearchResult | undefined,
): readonly TraceEventTimelineItem[] {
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
}

export function buildReplayTreeNodes(
  result: LineageSearchResult | undefined,
): readonly LineageTreeNode[] {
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
}
