import { Button, PageHeader, StatCard } from '@integrena/ui';
import { AlertTriangle, GitBranch, Package, RefreshCw, Send } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import { useLineageSearch, useOperatorSession } from '../../application';
import { canOperateCockpit } from '../../domain';
import {
  type CockpitNavigateFn,
  formatInteger,
  RawSnippetSheet,
  type RawSnippetTarget,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';
import { LineageMeterAndOrdersSection } from './lineage/LineageMeterAndOrdersSection';
import { LineageDiagnosisBanner, LineageSearchControls } from './lineage/LineageSearchHeader';
import { LineageTraceSections } from './lineage/LineageTraceSections';
import { buildLineageBatchColumns, buildLineageDeliveryColumns } from './lineage/lineage-columns';
import { buildReplayTreeNodes, buildTraceTimelineItems } from './lineage/lineage-view-helpers';

export interface LineageSearchPageProps {
  readonly initialQuery?: string;
  readonly onQueryChange?: (nextQuery: string) => void;
  readonly onOpenJob: (jobId: string) => void;
  readonly onNavigate?: CockpitNavigateFn;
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
  const result = lineageQuery.data;

  const handleSubmit = (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const clean = inputValue.trim();
    setSubmittedQuery(clean);
    onQueryChange?.(clean);
  };

  const verifiedCorrelationId = useMemo(
    () => result?.traces.find((t) => t.correlationId)?.correlationId ?? null,
    [result],
  );
  const primaryTraceId = result?.traces[0]?.traceId ?? null;
  const traceTimelineItems = useMemo(() => buildTraceTimelineItems(result), [result]);
  const replayTreeNodes = useMemo(() => buildReplayTreeNodes(result), [result]);

  const batchColumns = useMemo(
    () =>
      buildLineageBatchColumns({
        canOperate,
        verifiedCorrelationId,
        primaryTraceId,
        onInspectSnippet: setSnippetTarget,
        onReplaySeed: setReplaySeed,
        onNavigate,
      }),
    [canOperate, onNavigate, primaryTraceId, verifiedCorrelationId],
  );

  const deliveryColumns = useMemo(
    () =>
      buildLineageDeliveryColumns({
        canOperate,
        verifiedCorrelationId,
        primaryTraceId,
        onReplaySeed: setReplaySeed,
      }),
    [canOperate, primaryTraceId, verifiedCorrelationId],
  );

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

      <LineageSearchControls
        inputValue={inputValue}
        submittedQuery={submittedQuery}
        isLoading={lineageQuery.isLoading}
        problem={lineageQuery.problem}
        onInputChange={setInputValue}
        onSubmit={handleSubmit}
        onRetry={() => void lineageQuery.refetch()}
      />

      {result ? (
        <div className="space-y-6">
          <LineageDiagnosisBanner diagnosis={result.diagnosis} />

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

          <LineageMeterAndOrdersSection
            result={result}
            canOperate={canOperate}
            verifiedCorrelationId={verifiedCorrelationId}
            primaryTraceId={primaryTraceId}
            onOpenJob={onOpenJob}
            onReplaySeed={setReplaySeed}
            onNavigate={onNavigate}
          />

          <LineageTraceSections
            result={result}
            submittedQuery={submittedQuery}
            verifiedCorrelationId={verifiedCorrelationId}
            primaryTraceId={primaryTraceId}
            batchColumns={batchColumns}
            deliveryColumns={deliveryColumns}
            replayTreeNodes={replayTreeNodes}
            traceTimelineItems={traceTimelineItems}
            onSelectTrace={(traceId) => {
              setInputValue(traceId);
              setSubmittedQuery(traceId);
              onQueryChange?.(traceId);
            }}
            onNavigate={onNavigate}
          />
        </div>
      ) : null}

      <RawSnippetSheet target={snippetTarget} onClose={() => setSnippetTarget(null)} />
      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}
