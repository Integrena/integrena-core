import {
  Alert,
  AlertDescription,
  AlertTitle,
  Badge,
  Button,
  CopyableIdPill,
  formatLocalTimestamp,
  formatUtcTimestamp,
  FormSection,
  StatusBadge,
} from '@integrena/ui';
import { AlertTriangle, ArrowUpRight, RotateCcw, Send } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  DeliveryStatus,
  type LineageDeliverySummary,
  PlatformCapability,
} from '../../../domain';
import type { CockpitNavigateFn } from '../navigation';
import { ReadOnlyFieldGrid } from '../ReadOnlyFieldGrid';
import { formatInteger, mapOpsStatusTone } from '../status-mapping';
import { PayloadBodyBlock } from './PipelineSharedBlocks';

export interface OutboundStageViewProps {
  readonly deliveries: readonly LineageDeliverySummary[];
  readonly recordFocusId?: string | null;
  readonly recordFocusExternalId?: string | null;
  readonly showOpenDeliveryLink?: boolean;
  readonly canReplay?: boolean;
  readonly onReplayDelivery?: (delivery: LineageDeliverySummary) => void;
  readonly onNavigate?: CockpitNavigateFn;
}

function isRecordObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function OutboundStageView({
  deliveries,
  recordFocusId,
  recordFocusExternalId,
  showOpenDeliveryLink = true,
  canReplay = false,
  onReplayDelivery,
  onNavigate,
}: OutboundStageViewProps): React.JSX.Element {
  const [selectedIndex, setSelectedIndex] = useState(0);
  const [showFullBatchRequest, setShowFullBatchRequest] = useState(false);

  const safeIndex = selectedIndex < deliveries.length ? selectedIndex : 0;
  const active = deliveries[safeIndex] ?? null;

  const scopedRequestInfo = useMemo(() => {
    const req = active?.requestPayloadJson;
    if (!req) {
      return {
        displayed: null,
        hasRecordSlice: false,
        totalBatchItems: 0,
      };
    }
    const batchItems = Array.isArray(req['outages'])
      ? req['outages']
      : Array.isArray(req['events'])
        ? req['events']
        : Array.isArray(req['meterEvents'])
          ? req['meterEvents']
          : null;
    if (!batchItems || (!recordFocusId && !recordFocusExternalId)) {
      return {
        displayed: req,
        hasRecordSlice: false,
        totalBatchItems: batchItems ? batchItems.length : 0,
      };
    }
    const matched = batchItems.find((item) => {
      if (!isRecordObject(item)) return false;
      const itemId =
        item['meterEventId'] ?? item['meter_event_id'] ?? item['outageId'] ?? item['id'];
      const itemExtId =
        item['externalEventId'] ?? item['external_event_id'] ?? item['externalOutageId'];
      return (
        (recordFocusId && (itemId === recordFocusId || itemExtId === recordFocusId)) ||
        (recordFocusExternalId && itemExtId === recordFocusExternalId)
      );
    });
    if (!matched || !isRecordObject(matched)) {
      return {
        displayed: req,
        hasRecordSlice: false,
        totalBatchItems: batchItems.length,
      };
    }
    return {
      displayed: showFullBatchRequest
        ? req
        : {
            clusterRefId: req['clusterRefId'] ?? active?.sourceRefId ?? null,
            correlationId: req['correlationId'] ?? active?.correlationId ?? null,
            batchCount: batchItems.length,
            record: matched,
          },
      hasRecordSlice: batchItems.length > 1,
      totalBatchItems: batchItems.length,
    };
  }, [active, recordFocusId, recordFocusExternalId, showFullBatchRequest]);

  if (!active) {
    return (
      <FormSection title="Outbound Delivery">
        <div className="flex items-start gap-3 rounded-lg border border-dashed border-border bg-muted/20 p-6">
          <Send aria-hidden="true" className="mt-0.5 h-4 w-4 shrink-0 text-muted-foreground" />
          <div className="space-y-1 text-xs text-muted-foreground">
            <p className="font-medium text-foreground">No outbound deliveries recorded</p>
            <p>
              This record has not triggered an outbound delivery to an external destination system.
            </p>
          </div>
        </div>
      </FormSection>
    );
  }

  const isRetryable =
    active.status === DeliveryStatus.FAILED || active.status === DeliveryStatus.RETRYING;

  return (
    <div className="space-y-6">
      {deliveries.length > 1 ? (
        <div className="flex flex-wrap items-center gap-2">
          {deliveries.map((dlv, idx) => {
            const isSelected = idx === safeIndex;
            return (
              <Button
                key={dlv.id}
                type="button"
                size="xs"
                variant={isSelected ? 'secondary' : 'outline'}
                aria-pressed={isSelected}
                onClick={() => {
                  setSelectedIndex(idx);
                  setShowFullBatchRequest(false);
                }}
                className="h-auto gap-2 py-1"
              >
                <span className="font-mono font-semibold">{dlv.targetSystem}</span>
                <StatusBadge label={dlv.status} tone={mapOpsStatusTone(dlv.status)} />
                {dlv.httpStatusCode !== null ? (
                  <span className="font-mono text-muted-foreground">HTTP {dlv.httpStatusCode}</span>
                ) : null}
              </Button>
            );
          })}
        </div>
      ) : null}

      {active.errorCode || active.errorDetail ? (
        <Alert variant="destructive">
          <AlertTriangle aria-hidden="true" className="h-4 w-4" />
          <AlertTitle className="font-mono text-xs font-semibold">
            {active.errorCode ?? 'DELIVERY_ERROR'}
          </AlertTitle>
          {active.errorDetail ? (
            <AlertDescription className="text-xs">{active.errorDetail}</AlertDescription>
          ) : null}
        </Alert>
      ) : null}

      <FormSection
        title="Outbound Delivery Overview"
        actions={
          <div className="flex flex-wrap items-center gap-2">
            {showOpenDeliveryLink && onNavigate ? (
              <Button
                type="button"
                variant="outline"
                size="xs"
                className="gap-1"
                onClick={() =>
                  onNavigate({
                    to: '/deliveries/$deliveryId',
                    deliveryId: active.id,
                  })
                }
              >
                <span>Open Delivery Detail</span>
                <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
              </Button>
            ) : null}
            {isRetryable && onReplayDelivery ? (
              <Button
                type="button"
                size="xs"
                disabled={!canReplay}
                title={
                  !canReplay
                    ? `Requires ${PlatformCapability.OPS_OPERATOR} (preview) / ${PlatformCapability.OPS_REPLAY_ADMIN} (execute)`
                    : 'Inspect or replay failed delivery with mandatory audit reason'
                }
                onClick={() => onReplayDelivery(active)}
                className="gap-1"
              >
                <RotateCcw aria-hidden="true" className="h-3 w-3" />
                <span>Replay Delivery</span>
              </Button>
            ) : null}
          </div>
        }
      >
        <ReadOnlyFieldGrid
          items={[
            {
              key: 'targetSystem',
              label: 'Target System',
              value: <span className="font-mono text-xs font-semibold">{active.targetSystem}</span>,
            },
            {
              key: 'transport',
              label: 'Transport',
              value: <span className="font-mono text-xs">{active.transport}</span>,
            },
            {
              key: 'status',
              label: 'Delivery Status',
              value: <StatusBadge label={active.status} tone={mapOpsStatusTone(active.status)} />,
            },
            {
              key: 'httpStatusCode',
              label: 'HTTP Status',
              value: (
                <span className="font-mono text-xs tabular-nums">
                  {active.httpStatusCode ?? '—'}
                </span>
              ),
            },
            {
              key: 'attemptCount',
              label: 'Delivery Attempts',
              value: (
                <span className="font-mono text-xs tabular-nums">
                  {active.attemptCount !== null && active.attemptCount !== undefined
                    ? `${formatInteger(active.attemptCount)}x`
                    : '—'}
                </span>
              ),
            },
            {
              key: 'recordCount',
              label: 'Records in Payload',
              value: (
                <span className="font-mono text-xs tabular-nums">
                  {active.recordCount !== null && active.recordCount !== undefined
                    ? formatInteger(active.recordCount)
                    : '—'}
                </span>
              ),
            },
            {
              key: 'externalAckId',
              label: 'External ACK ID',
              value: active.externalAckId ? (
                <CopyableIdPill value={active.externalAckId} truncateLength={28} />
              ) : (
                <span className="text-xs text-muted-foreground">—</span>
              ),
            },
            {
              key: 'id',
              label: 'Delivery ID',
              value: <CopyableIdPill value={active.id} truncateLength={26} />,
            },
            ...(active.sourceRefId
              ? [
                  {
                    key: 'sourceRef',
                    label: 'Source Reference',
                    value: (
                      <span className="font-mono text-xs">
                        {active.sourceRefType ? `${active.sourceRefType}: ` : ''}
                        {active.sourceRefId}
                      </span>
                    ),
                  },
                ]
              : []),
            ...(active.correlationId
              ? [
                  {
                    key: 'correlationId',
                    label: 'Correlation / Batch ID',
                    value: <CopyableIdPill value={active.correlationId} truncateLength={26} />,
                  },
                ]
              : []),
            ...(active.idempotencyKey
              ? [
                  {
                    key: 'idempotencyKey',
                    label: 'Idempotency Key',
                    value: <CopyableIdPill value={active.idempotencyKey} truncateLength={30} />,
                  },
                ]
              : []),
            ...(active.createdAtUtc
              ? [
                  {
                    key: 'createdAtUtc',
                    label: 'Created At',
                    value: (
                      <span
                        title={formatUtcTimestamp(active.createdAtUtc)}
                        className="font-mono text-xs tabular-nums"
                      >
                        {formatLocalTimestamp(active.createdAtUtc)}
                      </span>
                    ),
                  },
                ]
              : []),
            ...(active.deliveredAtUtc
              ? [
                  {
                    key: 'deliveredAtUtc',
                    label: 'Delivered At',
                    value: (
                      <span
                        title={formatUtcTimestamp(active.deliveredAtUtc)}
                        className="font-mono text-xs tabular-nums"
                      >
                        {formatLocalTimestamp(active.deliveredAtUtc)}
                      </span>
                    ),
                  },
                ]
              : []),
            ...(active.outboundPayloadUri
              ? [
                  {
                    key: 'outboundPayloadUri',
                    label: 'Outbound Payload URI',
                    value: <CopyableIdPill value={active.outboundPayloadUri} truncateLength={32} />,
                  },
                ]
              : []),
          ]}
        />
      </FormSection>

      <FormSection title="Outbound Payloads (What We Sent & Response)">
        <div className="space-y-5">
          <PayloadBodyBlock
            title="Request Sent"
            payload={scopedRequestInfo.displayed}
            badge={
              scopedRequestInfo.hasRecordSlice ? (
                <Badge variant="outline" className="text-xs">
                  {showFullBatchRequest
                    ? `Full batch (${scopedRequestInfo.totalBatchItems} records)`
                    : 'Scoped to this record'}
                </Badge>
              ) : undefined
            }
            headerExtra={
              scopedRequestInfo.hasRecordSlice ? (
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() => setShowFullBatchRequest((prev) => !prev)}
                >
                  {showFullBatchRequest
                    ? 'Show this record only'
                    : `Show full batch payload (${scopedRequestInfo.totalBatchItems})`}
                </Button>
              ) : undefined
            }
            emptyText={
              active.outboundPayloadUri
                ? `Payload stored in object storage: ${active.outboundPayloadUri}`
                : 'No inline request payload captured for this delivery.'
            }
          />

          <PayloadBodyBlock
            title="Destination Response"
            payload={active.responsePayloadJson}
            badge={
              active.httpStatusCode !== null ? (
                <StatusBadge
                  label={`HTTP ${active.httpStatusCode}`}
                  tone={mapOpsStatusTone(
                    active.httpStatusCode >= 200 && active.httpStatusCode < 300
                      ? 'DELIVERED'
                      : 'FAILED',
                  )}
                />
              ) : undefined
            }
            emptyText="No inline destination response body recorded."
          />
        </div>
      </FormSection>
    </div>
  );
}
