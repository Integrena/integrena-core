import { type ApiProblem, err, ok, type Result } from '@integrena/ui/network';
import {
  type AuditLogItem,
  type BatchManifest,
  type ConnectionHealthItem,
  type DeliveryLedgerItem,
  type DeliveryReplayResult,
  type ExtractionJob,
  type ExtractionJobDetail,
  type HealthOverview,
  type LineageSearchResult,
  OperatorAuditAction,
  type OpsPage,
  type OutageItem,
  type PipelineSummary,
  type QuarantinePage,
  type RawSnippet,
  type ReplayExecuteCommand,
  type ReplayExecuteResult,
  type ReplayPreviewRequest,
  type ReplayPreviewResult,
  ReplayStatus,
  type ReprocessQuarantineResult,
  type SliceReplayResult,
} from '../domain';
import type {
  GetRawSnippetParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListDeliveriesParams,
  ListExtractionsParams,
  ListOutagesParams,
  ListQuarantineParams,
  OpsCockpitRepositoryPort,
} from '../ports';
import {
  SEED_AUDIT_LOGS,
  SEED_BATCHES,
  SEED_CONNECTIONS,
  SEED_DELIVERIES,
  SEED_EXTRACTION_JOBS,
  SEED_EXTRACTION_SLICES,
  SEED_HEALTH_OVERVIEW,
  SEED_LINEAGE_RESULT,
  SEED_LIVE_PROGRESS,
  SEED_OUTAGES,
  SEED_PIPELINES,
  SEED_QUARANTINE_ROWS,
  SEED_RAW_SNIPPET,
} from './seed-fixtures';

export class InMemoryOpsCockpitRepository implements OpsCockpitRepositoryPort {
  public auditLogs: AuditLogItem[] = [...SEED_AUDIT_LOGS];
  public failNextWith: ApiProblem | null = null;
  public lastReprocessCall: { readonly batchId: string; readonly reason: string } | null = null;
  public lastSliceReplayCall: {
    readonly jobId: string;
    readonly sliceId: string;
    readonly reason: string;
  } | null = null;
  public lastDeliveryReplayCall: {
    readonly deliveryId: string;
    readonly reason: string;
    readonly idempotencyKey?: string;
  } | null = null;
  public lastSurgicalPreviewCall: ReplayPreviewRequest | null = null;
  public lastSurgicalExecuteCall: ReplayExecuteCommand | null = null;

  private consumeForcedError<T>(): Result<T, ApiProblem> | null {
    if (this.failNextWith) {
      const problem = this.failNextWith;
      this.failNextWith = null;
      return err(problem);
    }
    return null;
  }

  async getHealthOverview(): Promise<Result<HealthOverview, ApiProblem>> {
    return this.consumeForcedError<HealthOverview>() ?? ok(SEED_HEALTH_OVERVIEW);
  }

  async listPipelines(): Promise<Result<readonly PipelineSummary[], ApiProblem>> {
    return this.consumeForcedError<readonly PipelineSummary[]>() ?? ok(SEED_PIPELINES);
  }

  async listBatches(params?: ListBatchesParams): Promise<Result<OpsPage<BatchManifest>, ApiProblem>> {
    const forced = this.consumeForcedError<OpsPage<BatchManifest>>();
    if (forced) return forced;
    const filtered = SEED_BATCHES.filter((b) => {
      if (params?.hesVendor && b.hesVendor !== params.hesVendor) return false;
      if (params?.status && b.status !== params.status) return false;
      return true;
    });
    const offset = params?.offset ?? 0;
    const limit = params?.limit ?? filtered.length;
    return ok({ items: filtered.slice(offset, offset + limit), totalCount: filtered.length });
  }

  async getBatchRawSnippet(params: GetRawSnippetParams): Promise<Result<RawSnippet, ApiProblem>> {
    const forced = this.consumeForcedError<RawSnippet>();
    if (forced) return forced;
    const offset = params.offset ?? 0;
    const length = params.length ?? 4096;
    const slice = SEED_RAW_SNIPPET.contentUtf8.slice(0, length);
    return ok({
      ...SEED_RAW_SNIPPET,
      batchId: params.batchId,
      offset,
      bytesReturned: slice.length,
      contentUtf8: slice,
    });
  }

  async listBatchQuarantine(
    params: ListQuarantineParams,
  ): Promise<Result<QuarantinePage, ApiProblem>> {
    const forced = this.consumeForcedError<QuarantinePage>();
    if (forced) return forced;
    const base = SEED_QUARANTINE_ROWS[params.batchId] ?? [];
    const filtered = params.reasonCode
      ? base.filter((row) => row.reasonCode === params.reasonCode)
      : base;
    const offset = params.offset ?? 0;
    const limit = params.limit ?? filtered.length;
    return ok({
      batchId: params.batchId,
      totalCount: filtered.length,
      rows: filtered.slice(offset, offset + limit),
    });
  }

  async reprocessQuarantine(
    batchId: string,
    reason: string,
  ): Promise<Result<ReprocessQuarantineResult, ApiProblem>> {
    const forced = this.consumeForcedError<ReprocessQuarantineResult>();
    if (forced) return forced;
    this.lastReprocessCall = { batchId, reason };
    const auditLogId = `ig_aud_reproc_${this.auditLogs.length + 1}`;
    this.auditLogs.unshift({
      id: auditLogId,
      actorSubject: 'ops-operator',
      action: OperatorAuditAction.QUARANTINE_REPROCESS,
      resourceType: 'AMI_BATCH',
      resourceId: batchId,
      reason,
      metadata: {},
      createdAtUtc: '2026-12-08T12:05:00Z',
    });
    return ok({
      batchId,
      quarantineUri: `s3://integrena-data/quarantine/${batchId}.jsonl`,
      reprocessWorkflowId: `wf-reprocess-${batchId}`,
      auditLogId,
    });
  }

  async listExtractions(
    params?: ListExtractionsParams,
  ): Promise<Result<OpsPage<ExtractionJob>, ApiProblem>> {
    const forced = this.consumeForcedError<OpsPage<ExtractionJob>>();
    if (forced) return forced;
    const filtered = SEED_EXTRACTION_JOBS.filter((job) => {
      if (params?.status && job.status !== params.status) return false;
      if (
        params?.requestedBySystem &&
        !job.requestedBySystem.includes(params.requestedBySystem)
      ) {
        return false;
      }
      return true;
    });
    return ok({ items: filtered, totalCount: filtered.length });
  }

  async getExtractionDetail(jobId: string): Promise<Result<ExtractionJobDetail, ApiProblem>> {
    const forced = this.consumeForcedError<ExtractionJobDetail>();
    if (forced) return forced;
    const job = SEED_EXTRACTION_JOBS.find((j) => j.id === jobId) ?? SEED_EXTRACTION_JOBS[0];
    return ok({
      job,
      slices: SEED_EXTRACTION_SLICES,
      liveProgress: SEED_LIVE_PROGRESS,
    });
  }

  async replayExtractionSlice(
    jobId: string,
    sliceId: string,
    reason: string,
  ): Promise<Result<SliceReplayResult, ApiProblem>> {
    const forced = this.consumeForcedError<SliceReplayResult>();
    if (forced) return forced;
    this.lastSliceReplayCall = { jobId, sliceId, reason };
    const auditLogId = `ig_aud_slice_${this.auditLogs.length + 1}`;
    this.auditLogs.unshift({
      id: auditLogId,
      actorSubject: 'ops-operator',
      action: OperatorAuditAction.EXTRACTION_SLICE_REPLAY,
      resourceType: 'EXTRACTION_SLICE',
      resourceId: sliceId,
      reason,
      metadata: { job_id: jobId },
      createdAtUtc: '2026-12-08T12:06:00Z',
    });
    return ok({
      jobId,
      sliceId,
      replayWorkflowId: `wf-replay-slice-${sliceId}`,
      auditLogId,
    });
  }

  async listDeliveries(
    params?: ListDeliveriesParams,
  ): Promise<Result<OpsPage<DeliveryLedgerItem>, ApiProblem>> {
    const forced = this.consumeForcedError<OpsPage<DeliveryLedgerItem>>();
    if (forced) return forced;
    const filtered = SEED_DELIVERIES.filter((d) => {
      if (params?.status && d.status !== params.status) return false;
      if (params?.targetSystem && !d.targetSystem.includes(params.targetSystem)) return false;
      if (params?.correlationId && d.correlationId !== params.correlationId) return false;
      return true;
    });
    const offset = params?.offset ?? 0;
    const limit = params?.limit ?? filtered.length;
    return ok({ items: filtered.slice(offset, offset + limit), totalCount: filtered.length });
  }

  async replayDelivery(
    deliveryId: string,
    reason: string,
    idempotencyKey?: string,
  ): Promise<Result<DeliveryReplayResult, ApiProblem>> {
    const forced = this.consumeForcedError<DeliveryReplayResult>();
    if (forced) return forced;
    this.lastDeliveryReplayCall = { deliveryId, reason, idempotencyKey };
    const auditLogId = `ig_aud_dlv_${this.auditLogs.length + 1}`;
    this.auditLogs.unshift({
      id: auditLogId,
      actorSubject: 'ops-operator',
      action: OperatorAuditAction.DELIVERY_REPLAY,
      resourceType: 'DELIVERY',
      resourceId: deliveryId,
      reason,
      metadata: idempotencyKey ? { idempotency_key: idempotencyKey } : {},
      createdAtUtc: '2026-12-08T12:07:00Z',
    });
    return ok({
      deliveryId,
      replayId: 'ig_rpl_01J9RPL0001',
      newTraceId: 'ig_trc_01J9TRC0002',
      auditLogId,
      wasIdempotencyHit: false,
    });
  }

  async listOutages(params?: ListOutagesParams): Promise<Result<OpsPage<OutageItem>, ApiProblem>> {
    const forced = this.consumeForcedError<OpsPage<OutageItem>>();
    if (forced) return forced;
    const filtered = SEED_OUTAGES.filter((o) => {
      if (params?.status && o.status !== params.status) return false;
      if (params?.feederId && !o.feederId?.includes(params.feederId)) return false;
      return true;
    });
    return ok({ items: filtered, totalCount: filtered.length });
  }

  async searchLineage(query: string): Promise<Result<LineageSearchResult, ApiProblem>> {
    const forced = this.consumeForcedError<LineageSearchResult>();
    if (forced) return forced;
    return ok({ ...SEED_LINEAGE_RESULT, query });
  }

  async getConnectionsHealth(): Promise<Result<readonly ConnectionHealthItem[], ApiProblem>> {
    return this.consumeForcedError<readonly ConnectionHealthItem[]>() ?? ok(SEED_CONNECTIONS);
  }

  async listAuditLog(
    params?: ListAuditLogParams,
  ): Promise<Result<OpsPage<AuditLogItem>, ApiProblem>> {
    const forced = this.consumeForcedError<OpsPage<AuditLogItem>>();
    if (forced) return forced;
    const filtered = this.auditLogs.filter((entry) => {
      if (params?.action && entry.action !== params.action) return false;
      if (params?.actorSubject && !entry.actorSubject.includes(params.actorSubject)) return false;
      return true;
    });
    return ok({ items: filtered, totalCount: filtered.length });
  }

  async previewReplay(
    request: ReplayPreviewRequest,
  ): Promise<Result<ReplayPreviewResult, ApiProblem>> {
    const forced = this.consumeForcedError<ReplayPreviewResult>();
    if (forced) return forced;
    this.lastSurgicalPreviewCall = request;
    return ok({
      targetId: request.targetId,
      targetType: request.targetType,
      targetStage: request.targetStage,
      affectedEntityCount: 2,
      totalRecordCount: 497,
      windowStartUtc: '2026-12-08T11:00:00Z',
      windowEndUtc: '2026-12-08T12:00:00Z',
      estimatedDurationSeconds: 18,
      willDeliverToEgress: request.targetStage === 'STAGE_3_SILVER_EGRESS',
      requiresIdempotencyKey: true,
    });
  }

  async executeReplay(
    command: ReplayExecuteCommand,
  ): Promise<Result<ReplayExecuteResult, ApiProblem>> {
    const forced = this.consumeForcedError<ReplayExecuteResult>();
    if (forced) return forced;
    this.lastSurgicalExecuteCall = command;
    const auditLogId = `ig_aud_surg_${this.auditLogs.length + 1}`;
    return ok({
      replayId: 'ig_rpl_01J9SURG001',
      traceId: 'ig_trc_01J9SURG001',
      targetStage: command.targetStage,
      targetType: command.targetType,
      targetId: command.targetId,
      status: ReplayStatus.INITIATED,
      initiatedAtUtc: '2026-12-08T12:08:00Z',
      auditLogId,
      wasIdempotencyHit: false,
    });
  }
}
