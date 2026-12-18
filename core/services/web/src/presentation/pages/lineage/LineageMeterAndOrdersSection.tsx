import { Button, CopyableIdPill, FormSection, StatusBadge } from '@integrena/ui';
import { ArrowUpRight, RotateCcw } from 'lucide-react';
import React from 'react';
import {
  KnownDataEntityKey,
  type LineageSearchResult,
  PlatformCapability,
  ReplayStage,
  ReplayTargetType,
} from '../../../domain';
import {
  type CockpitNavigateFn,
  formatRecordValueNode,
  mapOpsStatusTone,
  ReadOnlyFieldGrid,
  type ReplaySeed,
} from '../../shared';

export interface LineageMeterAndOrdersSectionProps {
  readonly result: LineageSearchResult;
  readonly canOperate: boolean;
  readonly verifiedCorrelationId: string | null;
  readonly primaryTraceId: string | null;
  readonly onOpenJob: (jobId: string) => void;
  readonly onReplaySeed: (seed: ReplaySeed) => void;
  readonly onNavigate?: CockpitNavigateFn;
}

export function LineageMeterAndOrdersSection({
  result,
  canOperate,
  verifiedCorrelationId,
  primaryTraceId,
  onOpenJob,
  onReplaySeed,
  onNavigate,
}: LineageMeterAndOrdersSectionProps): React.JSX.Element {
  const extractionJobId = result.extractionJobId ?? null;
  const hasOrders = Boolean(
    extractionJobId ||
      result.meterEventIds.length > 0 ||
      result.serviceOrderId ||
      result.workOrderId,
  );

  return (
    <>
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
                onReplaySeed({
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

      {hasOrders ? (
        <FormSection title="Correlated Orchestration & Orders">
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
    </>
  );
}
