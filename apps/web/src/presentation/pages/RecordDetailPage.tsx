import {
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  CopyableIdPill,
  formatUtcTimestamp,
  PageHeader,
  StatusBadge,
  StatusTone,
  type StatusToneValue,
} from '@integrena/ui';
import {
  AlertCircle,
  ArrowLeft,
  CheckCircle2,
  Clock,
  GitBranch,
  Loader2,
  RefreshCw,
  RotateCcw,
  Send,
} from 'lucide-react';
import React, { useState } from 'react';
import { useOperatorSession, useRecordDetail } from '../../application';
import {
  canOperateCockpit,
  type ExplorerEntityTypeValue,
  PipelineStageStatus,
  type PipelineStageStatusValue,
  type RecordStageCard,
  ReplayStage,
  ReplayTargetType,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';

export interface RecordDetailPageProps {
  readonly entityType: ExplorerEntityTypeValue;
  readonly recordId: string;
  readonly onNavigate: CockpitNavigateFn;
}

function stageTone(status: PipelineStageStatusValue): StatusToneValue {
  switch (status) {
    case PipelineStageStatus.SUCCEEDED:
      return StatusTone.HEALTHY;
    case PipelineStageStatus.FAILED:
      return StatusTone.CRITICAL;
    case PipelineStageStatus.QUARANTINED:
      return StatusTone.WARNING;
    case PipelineStageStatus.IN_FLIGHT:
      return StatusTone.REPLAY;
    case PipelineStageStatus.PENDING:
    case PipelineStageStatus.SKIPPED:
      return StatusTone.NEUTRAL;
  }
}

function StageStatusIcon({ status }: { readonly status: PipelineStageStatusValue }): React.JSX.Element {
  switch (status) {
    case PipelineStageStatus.SUCCEEDED:
      return <CheckCircle2 aria-hidden="true" className="h-4 w-4 text-status-healthy-fg" />;
    case PipelineStageStatus.FAILED:
    case PipelineStageStatus.QUARANTINED:
      return <AlertCircle aria-hidden="true" className="h-4 w-4 text-status-critical-fg" />;
    case PipelineStageStatus.IN_FLIGHT:
      return <Loader2 aria-hidden="true" className="h-4 w-4 animate-spin text-primary" />;
    default:
      return <Clock aria-hidden="true" className="h-4 w-4 text-muted-foreground" />;
  }
}

export function RecordDetailPage({
  entityType,
  recordId,
  onNavigate,
}: RecordDetailPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canReplay = canOperateCockpit(capabilities);
  const detailQuery = useRecordDetail(entityType, recordId);
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  const detail = detailQuery.data;

  const openStageReplay = (stage: RecordStageCard) => {
    if (!stage.replayTargetId || !stage.replayStage || !stage.replayTargetType) {
      return;
    }
    setReplaySeed({
      targetId: stage.replayTargetId,
      targetStage: stage.replayStage,
      targetType: stage.replayTargetType,
      correlationId: detail?.correlationId ?? null,
      originalPayloadJson: detail?.rawPayload
        ? JSON.stringify(detail.rawPayload, null, 2)
        : null,
    });
  };

  return (
    <div className="space-y-6">
      <PageHeader
        title={detail?.displayTitle ?? `Record ${recordId}`}
        description="Complete 4-stage pipeline status, raw vs normalized payload comparison, GEM crosswalk, and 1-click stage Replay."
        actions={
          <div className="flex items-center gap-2">
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => onNavigate({ to: '/explorer', entityType })}
              className="gap-1.5"
            >
              <ArrowLeft aria-hidden="true" className="h-4 w-4" />
              <span>Back to Explorer</span>
            </Button>
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => void detailQuery.refetch()}
              className="gap-1.5"
            >
              <RefreshCw aria-hidden="true" className="h-4 w-4" />
              <span>Refresh</span>
            </Button>
          </div>
        }
      />

      <ApiProblemBanner problem={detailQuery.problem} titlePrefix="Unable to load record pipeline" />

      {detailQuery.isLoading ? (
        <div className="flex items-center gap-2 rounded-lg border border-border bg-card p-6 text-sm text-muted-foreground">
          <Loader2 aria-hidden="true" className="h-4 w-4 animate-spin" />
          <span>Loading 4-stage record pipeline...</span>
        </div>
      ) : null}

      {detail ? (
        <>
          <div className="flex flex-wrap items-center gap-3">
            <StatusBadge label={detail.status} tone={mapOpsStatusTone(detail.status)} />
            <CopyableIdPill value={detail.recordId} prefixLabel="Record ID" />
            {detail.correlationId ? (
              <CopyableIdPill value={detail.correlationId} prefixLabel="Correlation" />
            ) : null}
          </div>

          {/* Complete 4-Stage Pipeline Strip */}
          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="flex items-center gap-2 text-base">
                <GitBranch aria-hidden="true" className="h-4 w-4 text-primary" />
                <span>4-Stage Pipeline Status</span>
              </CardTitle>
            </CardHeader>
            <CardContent>
              <div className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-4">
                {detail.stages.map((stage) => (
                  <div
                    key={stage.stageId}
                    className="flex flex-col justify-between rounded-xl border border-border bg-muted/20 p-4"
                  >
                    <div className="space-y-2">
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-mono text-xs font-semibold text-muted-foreground">
                          STAGE {stage.stageNumber}
                        </span>
                        <StatusBadge label={stage.status} tone={stageTone(stage.status)} />
                      </div>
                      <div className="flex items-center gap-2 text-sm font-semibold text-foreground">
                        <StageStatusIcon status={stage.status} />
                        <span>{stage.label}</span>
                      </div>
                      <p className="text-xs text-muted-foreground">{stage.summary}</p>
                      {stage.timestampUtc ? (
                        <div className="font-mono text-[11px] text-muted-foreground">
                          {formatUtcTimestamp(stage.timestampUtc)}
                        </div>
                      ) : null}
                    </div>

                    {stage.replayable && stage.replayTargetId ? (
                      <div className="mt-4 border-t border-border pt-3">
                        <Button
                          type="button"
                          size="sm"
                          variant={
                            stage.status === PipelineStageStatus.FAILED ||
                            stage.status === PipelineStageStatus.QUARANTINED
                              ? 'default'
                              : 'outline'
                          }
                          disabled={!canReplay}
                          onClick={() => openStageReplay(stage)}
                          className="w-full gap-1.5 text-xs"
                        >
                          <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                          <span>Replay Stage {stage.stageNumber}</span>
                        </Button>
                      </div>
                    ) : null}
                  </div>
                ))}
              </div>
            </CardContent>
          </Card>

          {/* Raw vs Normalized Side-by-Side */}
          <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
            <Card>
              <CardHeader className="pb-2">
                <CardTitle className="text-sm">Normalized Canonical Fields</CardTitle>
              </CardHeader>
              <CardContent>
                <pre className="max-h-72 overflow-auto rounded-lg border border-border bg-muted/30 p-3 font-mono text-xs text-foreground">
                  {JSON.stringify(detail.normalizedFields, null, 2)}
                </pre>
              </CardContent>
            </Card>

            <Card>
              <CardHeader className="pb-2">
                <CardTitle className="text-sm">Raw Source Payload</CardTitle>
              </CardHeader>
              <CardContent>
                {detail.rawPayload ? (
                  <pre className="max-h-72 overflow-auto rounded-lg border border-border bg-muted/30 p-3 font-mono text-xs text-foreground">
                    {JSON.stringify(detail.rawPayload, null, 2)}
                  </pre>
                ) : (
                  <p className="rounded-lg border border-dashed border-border p-4 text-xs text-muted-foreground">
                    No inline raw event captured. For AMI intervals, open the linked batch&apos;s
                    Bronze raw payload snippet from the Batches screen.
                  </p>
                )}
              </CardContent>
            </Card>
          </div>

          {/* GEM Crosswalk + Outbound Deliveries */}
          <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
            <Card>
              <CardHeader className="pb-2">
                <CardTitle className="text-sm">
                  Global Entity Map (GEM) Crosswalk ({detail.gemCrosswalk.length})
                </CardTitle>
              </CardHeader>
              <CardContent>
                {detail.gemCrosswalk.length === 0 ? (
                  <p className="text-xs text-muted-foreground">
                    No cross-system external IDs mapped yet for this entity.
                  </p>
                ) : (
                  <div className="space-y-2">
                    {detail.gemCrosswalk.map((g) => (
                      <div
                        key={g.id}
                        className="flex items-center justify-between rounded-lg border border-border bg-muted/20 px-3 py-2 text-xs"
                      >
                        <span className="font-semibold text-foreground">{g.externalSystem}</span>
                        <CopyableIdPill value={g.externalId} />
                      </div>
                    ))}
                  </div>
                )}
              </CardContent>
            </Card>

            <Card>
              <CardHeader className="pb-2">
                <CardTitle className="flex items-center gap-2 text-sm">
                  <Send aria-hidden="true" className="h-4 w-4 text-primary" />
                  <span>Outbound Deliveries ({detail.deliveries.length})</span>
                </CardTitle>
              </CardHeader>
              <CardContent>
                {detail.deliveries.length === 0 ? (
                  <p className="text-xs text-muted-foreground">
                    No outbound deliveries recorded yet.
                  </p>
                ) : (
                  <div className="space-y-2.5">
                    {detail.deliveries.map((dlv) => (
                      <div
                        key={dlv.id}
                        className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border bg-muted/20 p-3 text-xs"
                      >
                        <div className="space-y-0.5">
                          <div className="flex items-center gap-2">
                            <span className="font-semibold text-foreground">{dlv.targetSystem}</span>
                            <StatusBadge label={dlv.status} tone={mapOpsStatusTone(dlv.status)} />
                            {dlv.httpStatusCode ? (
                              <span className="font-mono text-muted-foreground">
                                HTTP {dlv.httpStatusCode}
                              </span>
                            ) : null}
                          </div>
                          {dlv.externalAckId ? (
                            <div className="font-mono text-muted-foreground">
                              ACK: {dlv.externalAckId}
                            </div>
                          ) : null}
                          {dlv.errorDetail ? (
                            <div className="text-destructive">{dlv.errorDetail}</div>
                          ) : null}
                        </div>
                        {dlv.status === 'FAILED' || dlv.status === 'RETRYING' ? (
                          <Button
                            type="button"
                            size="sm"
                            disabled={!canReplay}
                            onClick={() =>
                              setReplaySeed({
                                targetId: dlv.id,
                                targetType: ReplayTargetType.RECORD,
                                targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
                                correlationId: detail.correlationId,
                              })
                            }
                            className="h-7 gap-1 px-2.5 text-xs"
                          >
                            <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                            <span>Replay</span>
                          </Button>
                        ) : null}
                      </div>
                    ))}
                  </div>
                )}
              </CardContent>
            </Card>
          </div>
        </>
      ) : null}

      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}
