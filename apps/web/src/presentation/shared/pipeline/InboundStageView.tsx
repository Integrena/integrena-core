import {
  Badge,
  Button,
  CopyableIdPill,
  formatLocalTimestamp,
  formatUtcTimestamp,
  FormSection,
  StatusBadge,
} from '@integrena/ui';
import { ArrowDownLeft } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import type { DataRecordRawEventLineage } from '../../../domain';
import { ReadOnlyFieldGrid } from '../ReadOnlyFieldGrid';
import { formatBytesCompact, mapOpsStatusTone } from '../status-mapping';
import { PayloadBodyBlock } from './PipelineSharedBlocks';

export interface InboundStageViewProps {
  readonly rawEvent: DataRecordRawEventLineage | null | undefined;
  readonly recordFocusId?: string | null;
  readonly recordFocusExternalId?: string | null;
  readonly fallbackSourceSystem?: string | null;
  readonly fallbackReceivedAtUtc?: string | null;
}

function isRecordObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function InboundStageView({
  rawEvent,
  recordFocusId,
  recordFocusExternalId,
  fallbackSourceSystem,
  fallbackReceivedAtUtc,
}: InboundStageViewProps): React.JSX.Element {
  const [showFullBatch, setShowFullBatch] = useState(false);

  const scopedPayloadInfo = useMemo(() => {
    const req = rawEvent?.requestPayloadJson;
    if (!req) {
      return {
        displayed: null,
        hasRecordSlice: false,
        totalBatchItems: 0,
      };
    }
    const events = Array.isArray(req['events']) ? req['events'] : null;
    if (!events || (!recordFocusId && !recordFocusExternalId)) {
      return {
        displayed: req,
        hasRecordSlice: false,
        totalBatchItems: events ? events.length : 0,
      };
    }
    const matched = events.find((item) => {
      if (!isRecordObject(item)) return false;
      const extId = item['externalEventId'] ?? item['external_event_id'] ?? item['id'];
      const recId = item['meterEventId'] ?? item['recordId'] ?? item['id'];
      return (
        (recordFocusExternalId && extId === recordFocusExternalId) ||
        (recordFocusId && (recId === recordFocusId || extId === recordFocusId))
      );
    });
    if (!matched || !isRecordObject(matched)) {
      return {
        displayed: req,
        hasRecordSlice: false,
        totalBatchItems: events.length,
      };
    }
    return {
      displayed: showFullBatch
        ? req
        : {
            batchId: req['batchId'] ?? rawEvent?.correlationId ?? null,
            sourceTopic: req['sourceTopic'] ?? req['topic'] ?? null,
            record: matched,
          },
      hasRecordSlice: events.length > 1,
      totalBatchItems: events.length,
    };
  }, [rawEvent, recordFocusId, recordFocusExternalId, showFullBatch]);

  if (!rawEvent) {
    return (
      <div className="space-y-6">
        <FormSection title="Inbound Event Overview">
          <div className="flex items-start gap-3 rounded-lg border border-border/80 bg-muted/30 p-4">
            <ArrowDownLeft
              aria-hidden="true"
              className="mt-0.5 h-4 w-4 shrink-0 text-muted-foreground"
            />
            <div className="space-y-1 text-xs text-muted-foreground">
              <p className="font-medium text-foreground">
                No inline inbound audit payload recorded for this run.
              </p>
              <p>
                {fallbackSourceSystem
                  ? `Received from ${fallbackSourceSystem}${
                      fallbackReceivedAtUtc
                        ? ` at ${formatLocalTimestamp(fallbackReceivedAtUtc)}`
                        : ''
                    }. `
                  : ''}
                New stream batches and API/webhook ingestions persist full inbound request and
                response JSON in the audit ledger.
              </p>
            </div>
          </div>
        </FormSection>
      </div>
    );
  }

  return (
    <div className="space-y-6">
      <FormSection title="Inbound Event Overview">
        <ReadOnlyFieldGrid
          items={[
            {
              key: 'id',
              label: 'Inbound Audit ID',
              value: <CopyableIdPill value={rawEvent.id} truncateLength={26} />,
            },
            {
              key: 'sourceSystem',
              label: 'Source System',
              value: <span className="font-mono text-xs font-medium">{rawEvent.sourceSystem}</span>,
            },
            {
              key: 'eventType',
              label: 'Event Type / Topic',
              value: <span className="font-mono text-xs">{rawEvent.eventType}</span>,
            },
            {
              key: 'status',
              label: 'Status',
              value: (
                <StatusBadge label={rawEvent.status} tone={mapOpsStatusTone(rawEvent.status)} />
              ),
            },
            {
              key: 'httpStatusCode',
              label: 'HTTP Status',
              value: (
                <span className="font-mono text-xs tabular-nums">
                  {rawEvent.httpStatusCode ?? '—'}
                </span>
              ),
            },
            {
              key: 'payloadBytes',
              label: 'Payload Size',
              value: (
                <span className="font-mono text-xs tabular-nums">
                  {formatBytesCompact(rawEvent.payloadBytes)}
                </span>
              ),
            },
            {
              key: 'correlationId',
              label: 'Correlation / Batch ID',
              value: rawEvent.correlationId ? (
                <CopyableIdPill value={rawEvent.correlationId} truncateLength={26} />
              ) : (
                <span className="text-xs text-muted-foreground">—</span>
              ),
            },
            {
              key: 'receivedAtUtc',
              label: 'Received At',
              value: (
                <span
                  title={formatUtcTimestamp(rawEvent.receivedAtUtc)}
                  className="font-mono text-xs tabular-nums"
                >
                  {formatLocalTimestamp(rawEvent.receivedAtUtc)}
                </span>
              ),
            },
            {
              key: 'processedAtUtc',
              label: 'Processed At',
              value: rawEvent.processedAtUtc ? (
                <span
                  title={formatUtcTimestamp(rawEvent.processedAtUtc)}
                  className="font-mono text-xs tabular-nums"
                >
                  {formatLocalTimestamp(rawEvent.processedAtUtc)}
                </span>
              ) : (
                <span className="text-xs text-muted-foreground">—</span>
              ),
            },
            {
              key: 'payloadSha256',
              label: 'SHA-256 Digest',
              value: <CopyableIdPill value={rawEvent.payloadSha256} truncateLength={24} />,
            },
            ...(rawEvent.bronzeUri
              ? [
                  {
                    key: 'bronzeUri',
                    label: 'Bronze Object URI',
                    value: <CopyableIdPill value={rawEvent.bronzeUri} truncateLength={32} />,
                  },
                ]
              : []),
          ]}
        />
      </FormSection>

      <FormSection title="Inbound Payloads (What We Received & Response)">
        <div className="space-y-5">
          <PayloadBodyBlock
            title="Request Received"
            payload={scopedPayloadInfo.displayed}
            badge={
              scopedPayloadInfo.hasRecordSlice ? (
                <Badge variant="outline" className="text-xs">
                  {showFullBatch
                    ? `Full batch (${scopedPayloadInfo.totalBatchItems} events)`
                    : 'Scoped to this record'}
                </Badge>
              ) : undefined
            }
            headerExtra={
              scopedPayloadInfo.hasRecordSlice ? (
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() => setShowFullBatch((prev) => !prev)}
                >
                  {showFullBatch
                    ? 'Show this record only'
                    : `Show full batch payload (${scopedPayloadInfo.totalBatchItems})`}
                </Button>
              ) : undefined
            }
            emptyText="No inline request body was stored for this inbound event."
          />

          <PayloadBodyBlock
            title="Response Returned"
            payload={rawEvent.responsePayloadJson}
            badge={
              rawEvent.httpStatusCode !== null && rawEvent.httpStatusCode !== undefined ? (
                <StatusBadge
                  label={`HTTP ${rawEvent.httpStatusCode}`}
                  tone={mapOpsStatusTone(
                    rawEvent.httpStatusCode >= 200 && rawEvent.httpStatusCode < 300
                      ? 'COMPLETED'
                      : 'FAILED',
                  )}
                />
              ) : undefined
            }
            emptyText="No inline response payload recorded for this inbound event."
          />
        </div>
      </FormSection>
    </div>
  );
}
