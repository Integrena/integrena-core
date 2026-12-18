import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  BatchManifest,
  ExtractionJob,
  ExtractionJobDetail,
  HealthOverview,
  OpsPage,
  PipelineSummary,
  QuarantinePage,
  RawSnippet,
  ReprocessQuarantineResult,
  SliceReplayResult,
} from '../../../domain';
import type {
  GetRawSnippetParams,
  ListBatchesParams,
  ListExtractionsParams,
  ListQuarantineParams,
} from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import {
  BatchesListWireSchema,
  ExtractionDetailWireSchema,
  type ExtractionJobWireSchema,
  ExtractionsListWireSchema,
  HealthOverviewWireSchema,
  PipelinesListWireSchema,
  QuarantinePageWireSchema,
  RawSnippetWireSchema,
  ReprocessQuarantineWireSchema,
  SliceReplayWireSchema,
} from '../schemas';

function mapExtractionJob(j: ReturnType<typeof ExtractionJobWireSchema.parse>): ExtractionJob {
  return {
    id: j.id,
    correlationId: j.correlation_id,
    temporalWorkflowId: j.temporal_workflow_id,
    requestedBySystem: j.requested_by_system,
    rangeStartUtc: j.range_start_utc,
    rangeEndUtc: j.range_end_utc,
    deliveryMode: j.delivery_mode,
    totalSlices: j.total_slices,
    completedSlices: j.completed_slices,
    failedSlices: j.failed_slices,
    status: j.status,
    createdAtUtc: j.created_at_utc,
    completedAtUtc: j.completed_at_utc,
  };
}

export class OperationsHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async getHealthOverview(signal?: AbortSignal): Promise<Result<HealthOverview, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/health/overview', { signal });
    return parseAndMapResult(
      raw,
      HealthOverviewWireSchema,
      (w) => ({
        utilityId: w.utility_id,
        env: w.env,
        intervalCompletenessPct: w.interval_completeness_pct,
        rawRows24h: w.raw_rows_24h,
        validRows24h: w.valid_rows_24h,
        quarantinedRows24h: w.quarantined_rows_24h,
        duplicateRows24h: w.duplicate_rows_24h,
        activeExtractionJobs: w.active_extraction_jobs,
        openMeterEvents: w.open_meter_events,
        escalatedMeterEvents: w.escalated_meter_events,
        failedDeliveries24h: w.failed_deliveries_24h,
        computedAtUtc: w.computed_at_utc,
      }),
      'GET /api/v1/health/overview',
      this.logger,
    );
  }

  public async listPipelines(
    signal?: AbortSignal,
  ): Promise<Result<readonly PipelineSummary[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/pipelines', { signal });
    return parseAndMapResult(
      raw,
      PipelinesListWireSchema,
      (w) =>
        w.items.map((p) => ({
          pipelineId: p.pipeline_id,
          name: p.name,
          stages: p.stages.map((s) => ({
            stageId: s.stage_id,
            label: s.label,
            kind: s.kind,
            processed24h: s.processed_24h,
            failed24h: s.failed_24h,
            lagCount: s.lag_count,
          })),
          edges: p.edges.map((e) => ({
            sourceStageId: e.source_stage_id,
            targetStageId: e.target_stage_id,
          })),
        })),
      'GET /api/v1/pipelines',
      this.logger,
    );
  }

  public async listBatches(
    params?: ListBatchesParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<BatchManifest>, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/batches', {
      signal,
      params: {
        status: params?.status,
        hes_vendor: params?.hesVendor,
        correlation_id: params?.correlationId,
        from_utc: params?.fromUtc,
        to_utc: params?.toUtc,
        limit: params?.limit,
        offset: params?.offset,
      },
    });
    return parseAndMapResult(
      raw,
      BatchesListWireSchema,
      (w) => ({
        totalCount: w.total_count,
        items: w.items.map((b) => ({
          id: b.id,
          hesVendor: b.hes_vendor,
          hesEndpointKey: b.hes_endpoint_key,
          correlationId: b.correlation_id,
          bronzeUri: b.bronze_uri,
          bronzeSha256: b.bronze_sha256,
          bronzeBytes: b.bronze_bytes,
          silverUri: b.silver_uri,
          quarantineUri: b.quarantine_uri,
          rawRowCount: b.raw_row_count,
          validRowCount: b.valid_row_count,
          quarantinedRowCount: b.quarantined_row_count,
          duplicateRowCount: b.duplicate_row_count,
          isZeroLossBalanced: b.is_zero_loss_balanced,
          status: b.status,
          receivedAtUtc: b.received_at_utc,
          normalizedAtUtc: b.normalized_at_utc,
        })),
      }),
      'GET /api/v1/batches',
      this.logger,
    );
  }

  public async getBatchRawSnippet(
    params: GetRawSnippetParams,
    signal?: AbortSignal,
  ): Promise<Result<RawSnippet, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/batches/${encodeURIComponent(params.batchId)}/raw-snippet`,
      { signal, params: { offset: params.offset, length: params.length } },
    );
    return parseAndMapResult(
      raw,
      RawSnippetWireSchema,
      (w) => ({
        batchId: w.batch_id,
        bronzeUri: w.bronze_uri,
        bronzeSha256: w.bronze_sha256,
        offset: w.offset,
        bytesReturned: w.bytes_returned,
        contentUtf8: w.content_utf8,
      }),
      'GET /api/v1/batches/{batch_id}/raw-snippet',
      this.logger,
    );
  }

  public async listBatchQuarantine(
    params: ListQuarantineParams,
    signal?: AbortSignal,
  ): Promise<Result<QuarantinePage, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/batches/${encodeURIComponent(params.batchId)}/quarantine`,
      {
        signal,
        params: {
          reason_code: params.reasonCode,
          limit: params.limit,
          offset: params.offset,
        },
      },
    );
    return parseAndMapResult(
      raw,
      QuarantinePageWireSchema,
      (w) => ({
        batchId: w.batch_id,
        totalCount: w.total_count,
        rows: w.rows.map((r) => ({
          meterSerial: r.meter_serial,
          reasonCode: r.reason_code,
          remediationHint: r.remediation_hint,
          intervalStartUtc: r.interval_start_utc,
          obisCode: r.obis_code,
          rawValue: r.raw_value,
          detail: r.detail,
          rawByteOffset: r.raw_byte_offset,
          rawByteLength: r.raw_byte_length,
        })),
      }),
      'GET /api/v1/batches/{batch_id}/quarantine',
      this.logger,
    );
  }

  public async reprocessQuarantine(
    batchId: string,
    reason: string,
  ): Promise<Result<ReprocessQuarantineResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/batches/${encodeURIComponent(batchId)}/quarantine/reprocess`,
      { reason },
    );
    return parseAndMapResult(
      raw,
      ReprocessQuarantineWireSchema,
      (w) => ({
        batchId: w.batch_id,
        quarantineUri: w.quarantine_uri,
        reprocessWorkflowId: w.reprocess_workflow_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/batches/{batch_id}/quarantine/reprocess',
      this.logger,
      202,
    );
  }

  public async listExtractions(
    params?: ListExtractionsParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<ExtractionJob>, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/extractions', {
      signal,
      params: {
        status: params?.status,
        requested_by_system: params?.requestedBySystem,
        hes_vendor: params?.hesVendor,
        from_utc: params?.fromUtc,
        to_utc: params?.toUtc,
        limit: params?.limit,
        offset: params?.offset,
      },
    });
    return parseAndMapResult(
      raw,
      ExtractionsListWireSchema,
      (w) => ({
        totalCount: w.total_count,
        items: w.items.map((j) => mapExtractionJob(j)),
      }),
      'GET /api/v1/extractions',
      this.logger,
    );
  }

  public async getExtractionDetail(
    jobId: string,
    signal?: AbortSignal,
  ): Promise<Result<ExtractionJobDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/extractions/${encodeURIComponent(jobId)}`,
      { signal },
    );
    return parseAndMapResult(
      raw,
      ExtractionDetailWireSchema,
      (w) => ({
        job: mapExtractionJob(w.job),
        slices: w.slices.map((s) => ({
          id: s.id,
          jobId: s.job_id,
          hesVendor: s.hes_vendor,
          hesEndpointKey: s.hes_endpoint_key,
          sliceStartUtc: s.slice_start_utc,
          sliceEndUtc: s.slice_end_utc,
          meterCount: s.meter_count,
          status: s.status,
          batchManifestId: s.batch_manifest_id,
          lastErrorCode: s.last_error_code,
          lastErrorDetail: s.last_error_detail,
          dispatchedAtUtc: s.dispatched_at_utc,
          completedAtUtc: s.completed_at_utc,
        })),
        liveProgress: w.live_progress
          ? {
              correlationId: w.live_progress.correlation_id,
              totalSlices: w.live_progress.total_slices,
              dispatchedSlices: w.live_progress.dispatched_slices,
              completedSlices: w.live_progress.completed_slices,
              failedSlices: w.live_progress.failed_slices,
              timedOutSlices: w.live_progress.timed_out_slices,
            }
          : null,
      }),
      'GET /api/v1/extractions/{job_id}',
      this.logger,
    );
  }

  public async replayExtractionSlice(
    jobId: string,
    sliceId: string,
    reason: string,
  ): Promise<Result<SliceReplayResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/extractions/${encodeURIComponent(jobId)}/slices/${encodeURIComponent(sliceId)}/replay`,
      { reason },
    );
    return parseAndMapResult(
      raw,
      SliceReplayWireSchema,
      (w) => ({
        jobId: w.job_id,
        sliceId: w.slice_id,
        replayWorkflowId: w.replay_workflow_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/extractions/{job_id}/slices/{slice_id}/replay',
      this.logger,
      202,
    );
  }
}
