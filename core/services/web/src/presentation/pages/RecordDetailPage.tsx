import {
  Alert,
  AlertDescription,
  AlertTitle,
  Button,
  PageHeader,
  Skeleton,
  StatusBadge,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import { ArrowUpRight, Lock, RefreshCw } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useConnectionEntityRecordDetail,
  useDataEntityRecordDetail,
  useOperatorSession,
  useWorkflowDetail,
} from '../../application';
import { canOperateCockpit, PlatformCapability, ReplayStage, ReplayTargetType } from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  RecordPipelinePanel,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';
import { RecordDataTab } from './record-detail/RecordDataTab';
import {
  resolveRecordDisplayTitle,
  resolveRecordFallbackMeta,
} from './record-detail/record-detail-helpers';

export interface RecordDetailConnectionScope {
  readonly connectionId: string;
  readonly entityId: string;
  readonly entityLabel?: string;
}

export type RecordDetailPageProps =
  | {
      readonly entityKey: string;
      readonly recordId: string;
      readonly connectionScope?: undefined;
      readonly onNavigate: CockpitNavigateFn;
    }
  | {
      readonly entityKey?: undefined;
      readonly recordId: string;
      readonly connectionScope: RecordDetailConnectionScope;
      readonly onNavigate: CockpitNavigateFn;
    };

export function RecordDetailPage(props: RecordDetailPageProps): React.JSX.Element {
  const { recordId, connectionScope, onNavigate } = props;
  const entityKey = props.connectionScope ? '' : props.entityKey;
  const { capabilities } = useOperatorSession();
  const canReplay = canOperateCockpit(capabilities);
  const connDetailQuery = useConnectionEntityRecordDetail(
    connectionScope?.connectionId ?? '',
    connectionScope?.entityId ?? '',
    connectionScope ? recordId : '',
  );
  const explorerDetailQuery = useDataEntityRecordDetail(
    connectionScope ? '' : entityKey,
    connectionScope ? '' : recordId,
  );
  const detailQuery = connectionScope ? connDetailQuery : explorerDetailQuery;
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  const detail = detailQuery.data;
  const linkedWorkflowId = detail?.lineage.workflowId ?? '';
  const workflowDetailQuery = useWorkflowDetail(linkedWorkflowId);

  const displayTitle = useMemo(
    () => resolveRecordDisplayTitle(detail, recordId),
    [detail, recordId],
  );
  const meta = useMemo(
    () => resolveRecordFallbackMeta(detail, displayTitle),
    [detail, displayTitle],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            <span>{displayTitle}</span>
            {meta.lifecycleBadgeValue ? (
              <StatusBadge
                label={meta.lifecycleBadgeValue}
                tone={mapOpsStatusTone(meta.lifecycleBadgeValue)}
              />
            ) : null}
          </span>
        }
        backButton={
          connectionScope
            ? {
                label: connectionScope.entityLabel
                  ? `Back to ${connectionScope.entityLabel}`
                  : 'Back to Entity',
                onClick: () =>
                  onNavigate({
                    to: '/connections/$connectionId/entities/$entityId',
                    connectionId: connectionScope.connectionId,
                    entityId: connectionScope.entityId,
                  }),
              }
            : {
                label: 'Back to Data Explorer',
                onClick: () =>
                  onNavigate({ to: '/explorer', entityKey: detail?.entityKey ?? entityKey }),
              }
        }
        actions={
          <>
            {linkedWorkflowId ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="gap-1.5"
                onClick={() =>
                  onNavigate({
                    to: '/workflows/$workflowId',
                    workflowId: linkedWorkflowId,
                  })
                }
              >
                <span>Open Batch Pipeline</span>
                <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
              </Button>
            ) : null}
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
          </>
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem}
        onRetry={() => void detailQuery.refetch()}
      />

      {detail?.piiMasked ? (
        <Alert className="border-status-warning-border bg-status-warning-bg">
          <Lock aria-hidden="true" className="h-4 w-4 text-status-warning-fg" />
          <AlertTitle className="text-sm font-medium text-foreground">
            Protected Personal Information Masked
          </AlertTitle>
          <AlertDescription className="text-xs text-muted-foreground">
            Grant the {PlatformCapability.PII_VIEWER} capability to inspect unmasked customer
            attributes (audited).
          </AlertDescription>
        </Alert>
      ) : null}

      {detailQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-10 w-64 rounded-lg" />
          <Skeleton className="h-56 w-full rounded-lg" />
        </div>
      ) : null}

      {detail ? (
        <Tabs
          key={`${
            connectionScope
              ? `${connectionScope.connectionId}:${connectionScope.entityId}`
              : (detail.entityKey ?? entityKey)
          }:${recordId}`}
          defaultValue="data"
          className="w-full space-y-6"
        >
          <TabsList variant="underline">
            <TabsTrigger value="data" variant="underline">
              Data
            </TabsTrigger>
            <TabsTrigger value="pipeline" variant="underline">
              Pipeline
            </TabsTrigger>
          </TabsList>

          <TabsContent value="data" className="m-0 space-y-6 outline-none">
            <RecordDataTab detail={detail} onNavigate={onNavigate} />
          </TabsContent>

          <TabsContent value="pipeline" className="m-0 space-y-6 outline-none">
            <RecordPipelinePanel
              rawEvent={detail.lineage.rawEvent}
              workflowId={linkedWorkflowId || null}
              workflowDetail={workflowDetailQuery.data ?? null}
              isLoadingWorkflow={workflowDetailQuery.isLoading}
              batches={detail.lineage.batches}
              traces={detail.lineage.traces}
              deliveries={detail.lineage.deliveries}
              recordFocusId={detail.recordId}
              recordFocusExternalId={meta.externalRecordKey}
              fallbackSourceSystem={meta.fallbackSourceSystem}
              fallbackReceivedAtUtc={meta.fallbackReceivedAtUtc}
              showOpenBatchButton
              showOpenDeliveryLink
              canReplay={canReplay}
              onReplayDelivery={(dlv) => {
                const primaryTrace = detail.lineage.traces[0];
                setReplaySeed({
                  targetId: dlv.id,
                  targetType: ReplayTargetType.RECORD,
                  targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
                  correlationId: dlv.correlationId ?? primaryTrace?.correlationId ?? null,
                  originalTraceId: primaryTrace?.traceId ?? null,
                });
              }}
              onNavigate={onNavigate}
            />
          </TabsContent>
        </Tabs>
      ) : null}

      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}
