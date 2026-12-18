import React, { useId, useMemo, useState } from 'react';
import {
  type DataRecordRawEventLineage,
  DeliveryStatus,
  type LineageBatchSummary,
  type LineageDeliverySummary,
  type LineageTraceItem,
  type WorkflowExecutionDetail,
  WorkflowExecutionStatus,
} from '../../../domain';
import type { CockpitNavigateFn } from '../navigation';
import { formatInteger } from '../status-mapping';
import { InboundStageView } from './InboundStageView';
import { OutboundStageView } from './OutboundStageView';
import {
  formatDurationCompact,
  PipelineProgressStepper,
  type PipelineStepperStep,
  type PipelineStepState,
} from './PipelineSharedBlocks';
import { WorkflowStageView } from './WorkflowStageView';

export type PipelineStepId = 'inbound' | 'workflow' | 'outbound';

export interface RecordPipelinePanelProps {
  readonly rawEvent?: DataRecordRawEventLineage | null;
  readonly workflowId?: string | null;
  readonly workflowDetail?: WorkflowExecutionDetail | null;
  readonly isLoadingWorkflow?: boolean;
  readonly batches?: readonly LineageBatchSummary[];
  readonly traces?: readonly LineageTraceItem[];
  readonly deliveries: readonly LineageDeliverySummary[];
  readonly recordFocusId?: string | null;
  readonly recordFocusExternalId?: string | null;
  readonly fallbackSourceSystem?: string | null;
  readonly fallbackReceivedAtUtc?: string | null;
  readonly showOpenBatchButton?: boolean;
  readonly showOpenDeliveryLink?: boolean;
  readonly canReplay?: boolean;
  readonly onReplayDelivery?: (delivery: LineageDeliverySummary) => void;
  readonly onNavigate: CockpitNavigateFn;
  readonly initialStep?: PipelineStepId;
}

function resolveInboundState(
  rawEvent: DataRecordRawEventLineage | null | undefined,
  fallbackSourceSystem: string | null | undefined,
): PipelineStepState {
  if (rawEvent) {
    const upper = rawEvent.status.toUpperCase();
    if (
      upper === 'FAILED' ||
      upper === 'QUARANTINED' ||
      upper === 'REJECTED_UNMAPPED_ROUTE' ||
      upper === 'REJECTED'
    ) {
      return 'failed';
    }
    return 'completed';
  }
  return fallbackSourceSystem ? 'completed' : 'skipped';
}

function resolveWorkflowState(
  workflowDetail: WorkflowExecutionDetail | null | undefined,
  workflowId: string | null | undefined,
  isLoadingWorkflow: boolean,
): PipelineStepState {
  if (isLoadingWorkflow) return 'pending';
  if (workflowDetail) {
    const st = workflowDetail.summary.status;
    if (st === WorkflowExecutionStatus.COMPLETED) return 'completed';
    if (
      st === WorkflowExecutionStatus.FAILED ||
      st === WorkflowExecutionStatus.TERMINATED ||
      st === WorkflowExecutionStatus.TIMED_OUT ||
      st === WorkflowExecutionStatus.CANCELED
    ) {
      return 'failed';
    }
    return 'pending';
  }
  return workflowId ? 'completed' : 'skipped';
}

function resolveOutboundState(deliveries: readonly LineageDeliverySummary[]): PipelineStepState {
  if (deliveries.length === 0) return 'skipped';
  if (deliveries.some((d) => d.status === DeliveryStatus.FAILED)) return 'failed';
  if (
    deliveries.some(
      (d) => d.status === DeliveryStatus.RETRYING || d.status === DeliveryStatus.IN_FLIGHT,
    )
  ) {
    return 'pending';
  }
  return 'completed';
}

function pickInitialStep(
  rawEvent: DataRecordRawEventLineage | null | undefined,
  workflowState: PipelineStepState,
  outboundState: PipelineStepState,
  deliveries: readonly LineageDeliverySummary[],
  explicit?: PipelineStepId,
): PipelineStepId {
  if (explicit) return explicit;
  if (outboundState === 'failed') return 'outbound';
  if (workflowState === 'failed') return 'workflow';
  if (rawEvent) return 'inbound';
  if (deliveries.length > 0) return 'outbound';
  return 'workflow';
}

export function RecordPipelinePanel({
  rawEvent,
  workflowId,
  workflowDetail,
  isLoadingWorkflow = false,
  batches = [],
  traces = [],
  deliveries,
  recordFocusId,
  recordFocusExternalId,
  fallbackSourceSystem,
  fallbackReceivedAtUtc,
  showOpenBatchButton = false,
  showOpenDeliveryLink = true,
  canReplay = false,
  onReplayDelivery,
  onNavigate,
  initialStep,
}: RecordPipelinePanelProps): React.JSX.Element {
  const panelIdPrefix = useId();
  const inboundState = resolveInboundState(rawEvent, fallbackSourceSystem);
  const workflowState = resolveWorkflowState(workflowDetail, workflowId, isLoadingWorkflow);
  const outboundState = resolveOutboundState(deliveries);

  const [activeStep, setActiveStep] = useState<PipelineStepId>(() =>
    pickInitialStep(rawEvent, workflowState, outboundState, deliveries, initialStep),
  );

  const steps = useMemo<readonly PipelineStepperStep<PipelineStepId>[]>(() => {
    const firstDlv = deliveries[0] ?? null;
    const inboundSubtitle = rawEvent
      ? `${rawEvent.sourceSystem} · ${rawEvent.status}`
      : fallbackSourceSystem
        ? `${fallbackSourceSystem} · stream`
        : 'Not recorded';

    const workflowSubtitle = workflowDetail
      ? `${workflowDetail.summary.status} · ${formatDurationCompact(workflowDetail.summary.executionDurationMs)}`
      : workflowId
        ? 'Linked workflow run'
        : 'No workflow linked';

    const outboundSubtitle = firstDlv
      ? [
          firstDlv.targetSystem,
          firstDlv.httpStatusCode !== null ? `HTTP ${firstDlv.httpStatusCode}` : firstDlv.status,
          firstDlv.attemptCount && firstDlv.attemptCount > 1
            ? `${formatInteger(firstDlv.attemptCount)}x`
            : null,
          deliveries.length > 1 ? `+${deliveries.length - 1}` : null,
        ]
          .filter(Boolean)
          .join(' · ')
      : 'No outbound delivery';

    return [
      {
        id: 'inbound',
        label: 'Inbound',
        subtitle: inboundSubtitle,
        state: inboundState,
      },
      {
        id: 'workflow',
        label: 'Workflow',
        subtitle: workflowSubtitle,
        state: workflowState,
      },
      {
        id: 'outbound',
        label: 'Outbound',
        subtitle: outboundSubtitle,
        state: outboundState,
      },
    ];
  }, [
    deliveries,
    fallbackSourceSystem,
    inboundState,
    outboundState,
    rawEvent,
    workflowDetail,
    workflowId,
    workflowState,
  ]);

  return (
    <div className="space-y-6">
      <PipelineProgressStepper
        idPrefix={panelIdPrefix}
        steps={steps}
        activeStepId={activeStep}
        onSelectStep={setActiveStep}
      />

      <div
        id={`${panelIdPrefix}-panel`}
        role="tabpanel"
        aria-labelledby={`${panelIdPrefix}-tab-${activeStep}`}
        className="outline-none"
      >
        {activeStep === 'inbound' ? (
          <InboundStageView
            rawEvent={rawEvent}
            recordFocusId={recordFocusId}
            recordFocusExternalId={recordFocusExternalId}
            fallbackSourceSystem={fallbackSourceSystem}
            fallbackReceivedAtUtc={fallbackReceivedAtUtc}
          />
        ) : null}

        {activeStep === 'workflow' ? (
          <WorkflowStageView
            workflowId={workflowId}
            workflowDetail={workflowDetail}
            isLoadingWorkflow={isLoadingWorkflow}
            batches={batches}
            traces={traces}
            showOpenBatchButton={showOpenBatchButton}
            onNavigate={onNavigate}
          />
        ) : null}

        {activeStep === 'outbound' ? (
          <OutboundStageView
            deliveries={deliveries}
            recordFocusId={recordFocusId}
            recordFocusExternalId={recordFocusExternalId}
            showOpenDeliveryLink={showOpenDeliveryLink}
            canReplay={canReplay}
            onReplayDelivery={onReplayDelivery}
            onNavigate={onNavigate}
          />
        ) : null}
      </div>
    </div>
  );
}
