import {
  Alert,
  AlertDescription,
  AlertTitle,
  Button,
  PageHeader,
  Skeleton,
  StatusBadge,
} from '@integrena/ui';
import { AlertTriangle, ArrowUpRight, RefreshCw, RotateCcw } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import {
  useDeliveryDetail,
  useOperatorSession,
  useReplayDelivery,
} from '../../application';
import {
  canExecuteReplay,
  DeliveryStatus,
  type LineageDeliverySummary,
  PlatformCapability,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  OutboundStageView,
} from '../shared';

export interface DeliveryDetailPageProps {
  readonly deliveryId: string;
  readonly onNavigate: CockpitNavigateFn;
}

export function DeliveryDetailPage({
  deliveryId,
  onNavigate,
}: DeliveryDetailPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canReplay = canExecuteReplay(capabilities);
  const cleanId = deliveryId.trim();

  const detailQuery = useDeliveryDetail(cleanId);
  const replayDeliveryMutation = useReplayDelivery();
  const resetReplayMutation = replayDeliveryMutation.reset;
  const [replayOpen, setReplayOpen] = useState(false);

  useEffect(() => {
    setReplayOpen(false);
    resetReplayMutation();
  }, [cleanId, resetReplayMutation]);

  const detail = detailQuery.data;

  const isRetryable =
    detail?.status === DeliveryStatus.FAILED || detail?.status === DeliveryStatus.RETRYING;

  const deliveryAsLineage = useMemo<readonly LineageDeliverySummary[]>(() => {
    if (!detail) return [];
    return [
      {
        id: detail.id,
        targetSystem: detail.targetSystem,
        transport: detail.transport,
        status: detail.status,
        externalAckId: detail.externalAckId,
        httpStatusCode: detail.httpStatusCode,
        errorCode: detail.errorCode,
        idempotencyKey: detail.idempotencyKey,
        sourceRefType: detail.sourceRefType,
        sourceRefId: detail.sourceRefId,
        correlationId: detail.correlationId,
        attemptCount: detail.attemptCount,
        recordCount: detail.recordCount,
        payloadSha256: detail.payloadSha256,
        errorDetail: detail.errorDetail,
        outboundPayloadUri: detail.outboundPayloadUri,
        requestPayloadJson: detail.requestPayloadJson,
        responsePayloadJson: detail.responsePayloadJson,
        createdAtUtc: detail.createdAtUtc,
        deliveredAtUtc: detail.deliveredAtUtc,
      },
    ];
  }, [detail]);

  const replayProblem =
    replayDeliveryMutation.data && !replayDeliveryMutation.data.ok
      ? replayDeliveryMutation.data.error
      : null;

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            <span>
              {detail ? `${detail.targetSystem} Delivery` : `Delivery ${cleanId}`}
            </span>
            {detail ? (
              <StatusBadge label={detail.status} tone={mapOpsStatusTone(detail.status)} />
            ) : null}
          </span>
        }
        backButton={{
          label: 'Back to Deliveries',
          onClick: () => onNavigate({ to: '/deliveries' }),
        }}
        actions={
          <>
            {detail?.workflowId ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="gap-1.5"
                onClick={() =>
                  onNavigate({
                    to: '/workflows/$workflowId',
                    workflowId: detail.workflowId ?? '',
                  })
                }
              >
                <span>Open Workflow Run</span>
                <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
              </Button>
            ) : null}
            {isRetryable ? (
              <Button
                type="button"
                size="sm"
                disabled={!canReplay}
                title={
                  !canReplay
                    ? `Requires ${PlatformCapability.OPS_REPLAY_ADMIN} capability`
                    : 'Replay failed delivery with mandatory audit reason'
                }
                onClick={() => {
                  replayDeliveryMutation.reset();
                  setReplayOpen(true);
                }}
                className="gap-1.5"
              >
                <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Replay Delivery</span>
              </Button>
            ) : null}
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={detailQuery.isFetching || !cleanId}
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
        titlePrefix="Delivery Detail Query Failed"
      />

      {!cleanId ? (
        <Alert variant="destructive">
          <AlertTriangle aria-hidden="true" className="h-4 w-4" />
          <AlertTitle>Invalid Delivery Identifier</AlertTitle>
          <AlertDescription>Return to Deliveries to select a valid delivery record.</AlertDescription>
        </Alert>
      ) : detailQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-36 w-full rounded-lg" />
          <Skeleton className="h-64 w-full rounded-lg" />
        </div>
      ) : detail ? (
        <OutboundStageView
          deliveries={deliveryAsLineage}
          showOpenDeliveryLink={false}
          canReplay={canReplay}
          onNavigate={onNavigate}
        />
      ) : null}

      <AuditedActionDialog
        open={replayOpen}
        onOpenChange={setReplayOpen}
        title="Replay Outbound Delivery (Stage 3)"
        description="Re-dispatches the normalized payload to the downstream system."
        targetLabel="Delivery Record"
        targetId={detail?.id ?? cleanId}
        confirmLabel="Trigger Audited Replay"
        showIdempotencyKey
        isPending={replayDeliveryMutation.isPending}
        problem={replayProblem}
        onConfirm={async ({ reason, idempotencyKey }) => {
          if (!detail) return false;
          const result = await replayDeliveryMutation.mutateAsync({
            deliveryId: detail.id,
            reason,
            idempotencyKey,
          });
          return result.ok;
        }}
      />
    </div>
  );
}
