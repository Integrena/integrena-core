import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  AuditLogItem,
  BatchManifest,
  ConnectionHealthItem,
  DeliveryLedgerItem,
  DeliveryReplayResult,
  ExtractionJob,
  ExtractionJobDetail,
  HealthOverview,
  LineageSearchResult,
  OpsPage,
  OutageItem,
  PipelineSummary,
  QuarantinePage,
  RawSnippet,
  ReplayExecuteCommand,
  ReplayExecuteResult,
  ReplayPreviewRequest,
  ReplayPreviewResult,
  ReprocessQuarantineResult,
  SliceReplayResult,
} from '../../domain';
import type {
  GetRawSnippetParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListDeliveriesParams,
  ListExtractionsParams,
  ListOutagesParams,
  ListQuarantineParams,
  OpsCockpitRepositoryPort,
} from '../../ports';
import { parseAndMapResult } from './parse-wire';
import {
  AuditLogListWireSchema,
  BatchesListWireSchema,
  ConnectionsHealthWireSchema,
  DeliveriesListWireSchema,
  DeliveryReplayWireSchema,
  ExtractionDetailWireSchema,
  ExtractionsListWireSchema,
  HealthOverviewWireSchema,
  LineageSearchWireSchema,
  OutagesListWireSchema,
  PipelinesListWireSchema,
  QuarantinePageWireSchema,
  RawSnippetWireSchema,
  ReplayExecuteWireSchema,
  ReplayPreviewWireSchema,
  ReprocessQuarantineWireSchema,
  SliceReplayWireSchema,
} from './schemas';

export class HttpOpsCockpitRepository implements OpsCockpitRepositoryPort {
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
        openOutages: w.open_outages,
        escalatedOutages: w.escalated_outages,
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
      {
        signal,
        params: {
          offset: params.offset,
          length: params.length,
        },
      },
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
        items: w.items.map((j) => ({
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
        })),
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
        job: {
          id: w.job.id,
          correlationId: w.job.correlation_id,
          temporalWorkflowId: w.job.temporal_workflow_id,
          requestedBySystem: w.job.requested_by_system,
          rangeStartUtc: w.job.range_start_utc,
          rangeEndUtc: w.job.range_end_utc,
          deliveryMode: w.job.delivery_mode,
          totalSlices: w.job.total_slices,
          completedSlices: w.job.completed_slices,
          failedSlices: w.job.failed_slices,
          status: w.job.status,
          createdAtUtc: w.job.created_at_utc,
          completedAtUtc: w.job.completed_at_utc,
        },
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

  public async listDeliveries(
    params?: ListDeliveriesParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<DeliveryLedgerItem>, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/deliveries', {
      signal,
      params: {
        target_system: params?.targetSystem,
        status: params?.status,
        correlation_id: params?.correlationId,
        external_ack_id: params?.externalAckId,
        from_utc: params?.fromUtc,
        to_utc: params?.toUtc,
        limit: params?.limit,
        offset: params?.offset,
      },
    });
    return parseAndMapResult(
      raw,
      DeliveriesListWireSchema,
      (w) => ({
        totalCount: w.total_count,
        items: w.items.map((d) => ({
          id: d.id,
          idempotencyKey: d.idempotency_key,
          targetSystem: d.target_system,
          transport: d.transport,
          sourceRefType: d.source_ref_type,
          sourceRefId: d.source_ref_id,
          correlationId: d.correlation_id,
          status: d.status,
          attemptCount: d.attempt_count,
          httpStatusCode: d.http_status_code,
          externalAckId: d.external_ack_id,
          payloadSha256: d.payload_sha256,
          outboundPayloadUri: d.outbound_payload_uri,
          errorCode: d.error_code,
          errorDetail: d.error_detail,
          recordCount: d.record_count,
          createdAtUtc: d.created_at_utc,
          deliveredAtUtc: d.delivered_at_utc,
        })),
      }),
      'GET /api/v1/deliveries',
      this.logger,
    );
  }

  public async replayDelivery(
    deliveryId: string,
    reason: string,
    idempotencyKey?: string,
  ): Promise<Result<DeliveryReplayResult, ApiProblem>> {
    const cleanKey = idempotencyKey?.trim() || undefined;
    const raw = await this.http.post<unknown>(
      `/api/v1/deliveries/${encodeURIComponent(deliveryId)}/replay`,
      {
        reason,
        idempotency_key: cleanKey,
      },
      { idempotencyKey: cleanKey },
    );
    return parseAndMapResult(
      raw,
      DeliveryReplayWireSchema,
      (w) => ({
        deliveryId: w.delivery_id,
        replayId: w.replay_id,
        newTraceId: w.new_trace_id,
        auditLogId: w.audit_log_id,
        wasIdempotencyHit: w.was_idempotency_hit,
      }),
      'POST /api/v1/deliveries/{delivery_id}/replay',
      this.logger,
      202,
    );
  }

  public async listOutages(
    params?: ListOutagesParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<OutageItem>, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/outages', {
      signal,
      params: {
        status: params?.status,
        feeder_id: params?.feederId,
        transformer_id: params?.transformerId,
        meter_serial: params?.meterSerial,
        from_utc: params?.fromUtc,
        to_utc: params?.toUtc,
        limit: params?.limit,
        offset: params?.offset,
      },
    });
    return parseAndMapResult(
      raw,
      OutagesListWireSchema,
      (w) => ({
        totalCount: w.total_count,
        items: w.items.map((o) => ({
          id: o.id,
          externalOutageId: o.external_outage_id,
          meterSerial: o.meter_serial,
          hesVendor: o.hes_vendor,
          severity: o.severity,
          status: o.status,
          servicePointId: o.service_point_id,
          transformerId: o.transformer_id,
          feederId: o.feeder_id,
          escalationGroupWorkflowId: o.escalation_group_workflow_id,
          detectedAtUtc: o.detected_at_utc,
          escalatedAtUtc: o.escalated_at_utc,
          restoredAtUtc: o.restored_at_utc,
        })),
      }),
      'GET /api/v1/outages',
      this.logger,
    );
  }

  public async searchLineage(
    query: string,
    signal?: AbortSignal,
  ): Promise<Result<LineageSearchResult, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/lineage/search', {
      signal,
      params: { q: query },
    });
    return parseAndMapResult(
      raw,
      LineageSearchWireSchema,
      (w) => ({
        query: w.query,
        diagnosis: {
          severity: w.diagnosis.severity,
          headline: w.diagnosis.headline,
          remediationHint: w.diagnosis.remediation_hint,
        },
        meterAsset: w.meter_asset
          ? {
              id: w.meter_asset.id,
              meterSerial: w.meter_asset.meter_serial,
              hesVendor: w.meter_asset.hes_vendor,
              hesEndpointKey: w.meter_asset.hes_endpoint_key,
              servicePointId: w.meter_asset.service_point_id,
              transformerId: w.meter_asset.transformer_id,
              feederId: w.meter_asset.feeder_id,
              status: w.meter_asset.status,
            }
          : null,
        batches: w.batches.map((b) => ({
          id: b.id,
          hesVendor: b.hes_vendor,
          bronzeUri: b.bronze_uri,
          bronzeSha256: b.bronze_sha256,
          silverUri: b.silver_uri,
          status: b.status,
          rawRowCount: b.raw_row_count,
          validRowCount: b.valid_row_count,
          quarantinedRowCount: b.quarantined_row_count,
        })),
        extractionJobId: w.extraction_job_id,
        extractionJobStatus: w.extraction_job_status,
        deliveries: w.deliveries.map((d) => ({
          id: d.id,
          targetSystem: d.target_system,
          transport: d.transport,
          status: d.status,
          externalAckId: d.external_ack_id,
          httpStatusCode: d.http_status_code,
          errorCode: d.error_code,
        })),
        outageIds: w.outage_ids,
        serviceOrderId: w.service_order_id,
        workOrderId: w.work_order_id,
        traces: w.traces.map((t) => ({
          traceId: t.trace_id,
          parentTraceId: t.parent_trace_id,
          originalTraceId: t.original_trace_id,
          correlationId: t.correlation_id,
          status: t.status,
          primaryLayer: t.primary_layer,
          replayCount: t.replay_count,
          createdAt: t.created_at,
        })),
      }),
      'GET /api/v1/lineage/search',
      this.logger,
    );
  }

  public async getConnectionsHealth(
    signal?: AbortSignal,
  ): Promise<Result<readonly ConnectionHealthItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/connections/health', { signal });
    return parseAndMapResult(
      raw,
      ConnectionsHealthWireSchema,
      (w) =>
        w.items.map((c) => ({
          connectionId: c.connection_id,
          name: c.name,
          vendor: c.vendor,
          protocol: c.protocol,
          endpointUrl: c.endpoint_url,
          reachable: c.reachable,
          circuitState: c.circuit_state,
          certStatus: c.cert_status,
          certExpiresAtUtc: c.cert_expires_at_utc,
          certDaysRemaining: c.cert_days_remaining,
          certSubject: c.cert_subject,
          detail: c.detail,
        })),
      'GET /api/v1/connections/health',
      this.logger,
    );
  }

  public async listAuditLog(
    params?: ListAuditLogParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<AuditLogItem>, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/audit-log', {
      signal,
      params: {
        actor_subject: params?.actorSubject,
        action: params?.action,
        resource_type: params?.resourceType,
        resource_id: params?.resourceId,
        from_utc: params?.fromUtc,
        to_utc: params?.toUtc,
        limit: params?.limit,
        offset: params?.offset,
      },
    });
    return parseAndMapResult(
      raw,
      AuditLogListWireSchema,
      (w) => ({
        totalCount: w.total_count,
        items: w.items.map((a) => ({
          id: a.id,
          actorSubject: a.actor_subject,
          action: a.action,
          resourceType: a.resource_type,
          resourceId: a.resource_id,
          reason: a.reason,
          metadata: a.metadata,
          createdAtUtc: a.created_at_utc,
        })),
      }),
      'GET /api/v1/audit-log',
      this.logger,
    );
  }

  public async previewReplay(
    request: ReplayPreviewRequest,
  ): Promise<Result<ReplayPreviewResult, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/replay/preview', {
      target_stage: request.targetStage,
      target_type: request.targetType,
      target_id: request.targetId,
      modified_payload: request.modifiedPayload ?? null,
    });
    return parseAndMapResult(
      raw,
      ReplayPreviewWireSchema,
      (w) => ({
        targetId: w.target_id,
        targetType: w.target_type,
        targetStage: w.target_stage,
        affectedEntityCount: w.affected_entity_count,
        totalRecordCount: w.total_record_count,
        windowStartUtc: w.window_start_utc,
        windowEndUtc: w.window_end_utc,
        estimatedDurationSeconds: w.estimated_duration_seconds,
        willDeliverToEgress: w.will_deliver_to_egress,
        requiresIdempotencyKey: w.requires_idempotency_key,
      }),
      'POST /api/v1/replay/preview',
      this.logger,
    );
  }

  public async executeReplay(
    command: ReplayExecuteCommand,
  ): Promise<Result<ReplayExecuteResult, ApiProblem>> {
    const cleanKey = command.idempotencyKey?.trim() || undefined;
    const raw = await this.http.post<unknown>(
      '/api/v1/replay/execute',
      {
        target_stage: command.targetStage,
        target_type: command.targetType,
        target_id: command.targetId,
        reason: command.reason,
        idempotency_key: cleanKey,
        original_trace_id: command.originalTraceId ?? null,
        correlation_id: command.correlationId ?? null,
        payload_override: command.payloadOverride ?? null,
      },
      { idempotencyKey: cleanKey },
    );
    return parseAndMapResult(
      raw,
      ReplayExecuteWireSchema,
      (w) => ({
        replayId: w.replay_id,
        traceId: w.trace_id,
        targetStage: w.target_stage,
        targetType: w.target_type,
        targetId: w.target_id,
        status: w.status,
        initiatedAtUtc: w.initiated_at_utc,
        auditLogId: w.audit_log_id,
        wasIdempotencyHit: w.was_idempotency_hit,
      }),
      'POST /api/v1/replay/execute',
      this.logger,
      202,
    );
  }
}
