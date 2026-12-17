import { type ApiProblem, err, ok, type Result } from '@integrena/ui/network';
import {
  type WorkflowActionResult,
  type WorkflowCatalogItem,
  WorkflowCategory,
  type WorkflowExecutionDetail,
  type WorkflowExecutionPage,
  type WorkflowExecutionSummary,
  type WorkflowSchedulePage,
  type WorkflowScheduleSummary,
  WorkflowTriggerKind,
} from '../../domain';
import type { ListWorkflowsParams } from '../../ports';
import { SEED_DELIVERIES } from '../seed-fixtures';
import type { InMemoryRepoContext } from './context';

export class InMemoryWorkflowsStore {
  private readonly ctx: InMemoryRepoContext;

  private workflowsData: WorkflowExecutionSummary[] = [
    {
      workflowId: 'sync:ig_con_local_sap_isu:ig_ent_local_meter_assets:seed',
      runId: 'run-wf-001',
      workflowType: 'energy.ConnectionEntitySyncWorkflow',
      displayName: 'SAP IS-U → Meter Assets',
      category: WorkflowCategory.CONNECTION_SYNC,
      triggerLabel: 'Scheduled',
      targetSummary: 'sap_isu · Meter Asset',
      status: 'COMPLETED',
      taskQueue: 'default',
      startTimeUtc: '2026-12-11T06:00:00Z',
      closeTimeUtc: '2026-12-11T06:00:04Z',
      executionDurationMs: 4120,
      historyLength: 14,
    },
    {
      workflowId: 'outage-esc:FDR-NORTH-12',
      runId: 'run-wf-002',
      workflowType: 'energy.OutageEscalationSweepWorkflow',
      displayName: 'Outage Escalation Sweep',
      category: WorkflowCategory.BUSINESS,
      triggerLabel: 'Scheduled',
      targetSummary: 'Feeder FDR-NORTH-12',
      status: 'RUNNING',
      taskQueue: 'critical',
      startTimeUtc: '2026-12-11T06:30:00Z',
      closeTimeUtc: null,
      executionDurationMs: null,
      historyLength: 18,
    },
  ];

  private schedulesData: WorkflowScheduleSummary[] = [
    {
      scheduleId: 'sched:sap-isu:meter-assets',
      workflowType: 'energy.ConnectionEntitySyncWorkflow',
      displayName: 'SAP IS-U → Meter Assets',
      category: WorkflowCategory.CONNECTION_SYNC,
      targetSummary: 'sap_isu · Meter Asset',
      paused: false,
      notes: null,
      cadenceLabel: 'Every 15m',
      nextActionUtc: '2026-12-11T07:45:00Z',
      recentActionCount: 12,
    },
  ];

  constructor(ctx: InMemoryRepoContext) {
    this.ctx = ctx;
  }

  public async listWorkflowCatalog(): Promise<Result<readonly WorkflowCatalogItem[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly WorkflowCatalogItem[]>();
    if (forced) return forced;
    return ok([
      {
        workflowType: 'energy.OutageBatchWorkflow',
        displayName: 'Real-Time Outage Processing',
        category: WorkflowCategory.BUSINESS,
        triggerKind: WorkflowTriggerKind.STREAM,
        taskQueue: 'critical',
        description:
          'Ingests HES outage telemetry micro-batches, enriches topology, and delivers clustered alerts to OMS.',
        latestRunId: null,
        latestRunStatus: null,
        latestRunStartedAtUtc: null,
      },
      {
        workflowType: 'energy.OutageEscalationSweepWorkflow',
        displayName: 'Outage Escalation Sweep',
        category: WorkflowCategory.BUSINESS,
        triggerKind: WorkflowTriggerKind.SCHEDULED,
        taskQueue: 'critical',
        description: 'Sweeps overdue open outages and escalates unresolved feeder incidents.',
        latestRunId: 'outage-esc:FDR-NORTH-12',
        latestRunStatus: 'RUNNING',
        latestRunStartedAtUtc: '2026-12-11T06:30:00Z',
      },
      {
        workflowType: 'energy.ConnectionEntitySyncWorkflow',
        displayName: 'Connection Entity Sync',
        category: WorkflowCategory.CONNECTION_SYNC,
        triggerKind: WorkflowTriggerKind.SCHEDULED,
        taskQueue: 'default',
        description: 'Syncs canonical entities from configured utility connections.',
        latestRunId: 'sync:ig_con_local_sap_isu:ig_ent_local_meter_assets:seed',
        latestRunStatus: 'COMPLETED',
        latestRunStartedAtUtc: '2026-12-11T06:00:00Z',
      },
    ]);
  }

  public async listWorkflows(
    params?: ListWorkflowsParams,
  ): Promise<Result<WorkflowExecutionPage, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowExecutionPage>();
    if (forced) return forced;
    let items = [...this.workflowsData];
    if (params?.status) items = items.filter((w) => w.status === params.status);
    if (params?.category) items = items.filter((w) => w.category === params.category);
    if (params?.taskQueue) items = items.filter((w) => w.taskQueue === params.taskQueue);
    if (params?.workflowType) items = items.filter((w) => w.workflowType === params.workflowType);
    if (params?.workflowIdPrefix) {
      const prefix = params.workflowIdPrefix;
      items = items.filter((w) => w.workflowId.startsWith(prefix));
    }
    return ok({ items, nextPageToken: null });
  }

  public async getWorkflowDetail(
    workflowId: string,
  ): Promise<Result<WorkflowExecutionDetail, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowExecutionDetail>();
    if (forced) return forced;
    const found = this.workflowsData.find((w) => w.workflowId === workflowId);
    if (!found) {
      return err({ code: 'NOT_FOUND', status: 404, message: `Workflow '${workflowId}' not found` });
    }
    return ok({
      summary: found,
      steps: [
        {
          eventId: 1,
          stepKind: 'WORKFLOW',
          name: found.workflowType,
          status: 'STARTED',
          attempt: 1,
          timestampUtc: found.startTimeUtc,
          durationMs: null,
          errorMessage: null,
        },
        {
          eventId: 5,
          stepKind: 'ACTIVITY',
          name: 'energy.execute_connection_entity_sync',
          status: 'COMPLETED',
          attempt: 1,
          timestampUtc: found.closeTimeUtc ?? found.startTimeUtc,
          durationMs: 320,
          errorMessage: null,
        },
      ],
      historyTruncated: false,
      totalHistoryLength: found.historyLength,
      correlationId: found.workflowId,
      rawEvent: {
        id: 'ig_raw_wf_001',
        sourceSystem: 'landis_gyr',
        eventType: 'stream:energy.outages.realtime',
        status: 'NORMALIZED',
        payloadSha256: 'a'.repeat(64),
        payloadBytes: 512,
        bronzeUri: null,
        correlationId: found.workflowId,
        httpStatusCode: 200,
        requestPayloadJson: {
          batchId: found.workflowId,
          receivedCount: 2,
          events: [
            { externalEventId: 'HES-OUT-001', meterSerial: 'MTR-LG-100001', severity: 'FEEDER' },
          ],
        },
        responsePayloadJson: { processedCount: 2, rejectedCount: 0, status: 'NORMALIZED' },
        receivedAtUtc: found.startTimeUtc ?? '2026-12-11T06:30:00Z',
        processedAtUtc: found.closeTimeUtc ?? found.startTimeUtc ?? '2026-12-11T06:30:01Z',
      },
      deliveries: SEED_DELIVERIES.slice(0, 1).map((d) => ({
        id: d.id,
        targetSystem: d.targetSystem,
        transport: d.transport,
        status: d.status,
        externalAckId: d.externalAckId,
        httpStatusCode: d.httpStatusCode,
        errorCode: d.errorCode,
        idempotencyKey: d.idempotencyKey,
        sourceRefType: d.sourceRefType,
        sourceRefId: d.sourceRefId,
        correlationId: d.correlationId,
        attemptCount: d.attemptCount,
        recordCount: d.recordCount,
        payloadSha256: d.payloadSha256,
        errorDetail: d.errorDetail,
        outboundPayloadUri: d.outboundPayloadUri,
        requestPayloadJson: { clusterRefId: d.sourceRefId, count: d.recordCount },
        responsePayloadJson: d.externalAckId
          ? { ackId: d.externalAckId, accepted: d.recordCount }
          : null,
        createdAtUtc: d.createdAtUtc,
        deliveredAtUtc: d.deliveredAtUtc,
      })),
      batchRecords: [
        {
          entityKey: 'meter_events',
          recordId: 'ig_mev_001',
          displayKey: 'HES-OUT-001',
          secondaryKey: 'MTR-LG-100001',
          summary: 'OUTAGE · FEEDER · FDR-NORTH-12',
          status: 'OPEN',
          deliveryStatus: 'DELIVERED',
        },
      ],
    });
  }

  public async cancelWorkflow(
    workflowId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.workflowsData = this.workflowsData.map((w) =>
      w.workflowId === workflowId ? { ...w, status: 'CANCELED' } : w,
    );
    return ok({ status: 'CANCELED', resourceId: workflowId, auditLogId: 'ig_aud_cancel' });
  }

  public async terminateWorkflow(
    workflowId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.workflowsData = this.workflowsData.map((w) =>
      w.workflowId === workflowId ? { ...w, status: 'TERMINATED' } : w,
    );
    return ok({ status: 'TERMINATED', resourceId: workflowId, auditLogId: 'ig_aud_term' });
  }

  public async listWorkflowSchedules(): Promise<Result<WorkflowSchedulePage, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowSchedulePage>();
    if (forced) return forced;
    return ok({ items: [...this.schedulesData], nextPageToken: null });
  }

  public async pauseSchedule(
    scheduleId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.schedulesData = this.schedulesData.map((s) =>
      s.scheduleId === scheduleId ? { ...s, paused: true } : s,
    );
    return ok({ status: 'PAUSED', resourceId: scheduleId, auditLogId: 'ig_aud_pause' });
  }

  public async unpauseSchedule(
    scheduleId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.schedulesData = this.schedulesData.map((s) =>
      s.scheduleId === scheduleId ? { ...s, paused: false } : s,
    );
    return ok({ status: 'ACTIVE', resourceId: scheduleId, auditLogId: 'ig_aud_unpause' });
  }

  public async triggerSchedule(
    scheduleId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    return ok({ status: 'TRIGGERED', resourceId: scheduleId, auditLogId: 'ig_aud_trigger' });
  }
}
