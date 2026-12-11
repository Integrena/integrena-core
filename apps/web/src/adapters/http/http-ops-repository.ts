import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  ActiveConnectionCard,
  AuditLogItem,
  BatchManifest,
  ConnectionDetail,
  ConnectionEntityConfig,
  ConnectionHealthItem,
  ConnectionSpec,
  ConnectionTestResult,
  ConnectorCatalogItem,
  CreateConnectionCommand,
  DeliveryLedgerItem,
  DeliveryReplayResult,
  DiscoveredEntity,
  ExplorerEntityTypeValue,
  ExplorerRecordsPage,
  ExtractionJob,
  ExtractionJobDetail,
  HealthOverview,
  LineageSearchResult,
  NotificationChannelValue,
  NotificationDeliveriesPage,
  NotificationInboxPage,
  NotificationPreferenceItem,
  NotificationRouteItem,
  NotificationSeverityValue,
  OpsPage,
  OutageItem,
  PipelineSummary,
  QuarantinePage,
  RawSnippet,
  RecordDetail,
  ReplayExecuteCommand,
  ReplayExecuteResult,
  ReplayPreviewRequest,
  ReplayPreviewResult,
  ReprocessQuarantineResult,
  RetryNotificationDeliveryResult,
  SaveConnectionEntityInput,
  SendTestNotificationResult,
  SliceReplayResult,
  SyncRun,
  UpdateConnectionCommand,
  UpsertNotificationRouteCommand,
  WorkflowActionResult,
  WorkflowExecutionDetail,
  WorkflowExecutionPage,
  WorkflowSchedulePage,
} from '../../domain';
import type {
  GetRawSnippetParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListDeliveriesParams,
  ListExtractionsParams,
  ListNotificationDeliveriesParams,
  ListNotificationInboxParams,
  ListOutagesParams,
  ListQuarantineParams,
  ListRecordsParams,
  ListSchedulesParams,
  ListWorkflowsParams,
  OpsCockpitRepositoryPort,
} from '../../ports';
import { parseAndMapResult } from './parse-wire';
import {
  AuditLogListWireSchema,
  BatchesListWireSchema,
  ConnectionDetailWireSchema,
  ConnectionEntitiesWireSchema,
  ConnectionEntityWireSchema,
  ConnectionListWireSchema,
  ConnectionsHealthWireSchema,
  ConnectionSpecWireSchema,
  ConnectionTestWireSchema,
  ConnectorCatalogWireSchema,
  DeliveriesListWireSchema,
  DeliveryReplayWireSchema,
  DiscoverEntitiesWireSchema,
  ExtractionDetailWireSchema,
  NotificationDeliveryListWireSchema,
  NotificationInboxListWireSchema,
  NotificationPreferenceListWireSchema,
  NotificationPreferenceWireSchema,
  NotificationRouteListWireSchema,
  NotificationRouteWireSchema,
  NotificationUnreadCountWireSchema,
  RetryNotificationDeliveryWireSchema,
  ScheduleListWireSchema,
  SendTestNotificationWireSchema,
  WorkflowActionWireSchema,
  WorkflowDetailWireSchema,
  WorkflowListWireSchema,
  ExtractionsListWireSchema,
  HealthOverviewWireSchema,
  LineageSearchWireSchema,
  OutagesListWireSchema,
  PipelinesListWireSchema,
  QuarantinePageWireSchema,
  RawSnippetWireSchema,
  RecordDetailWireSchema,
  RecordsListWireSchema,
  ReplayExecuteWireSchema,
  ReplayPreviewWireSchema,
  ReprocessQuarantineWireSchema,
  SliceReplayWireSchema,
  SyncRunsListWireSchema,
  SyncRunWireSchema,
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

  public async listRecords(
    params: ListRecordsParams,
    signal?: AbortSignal,
  ): Promise<Result<ExplorerRecordsPage, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/records', {
      signal,
      params: {
        entity_type: params.entityType,
        q: params.query,
        status: params.status,
        hes_vendor: params.hesVendor,
        batch_id: params.batchId,
        obis_code: params.obisCode,
        limit: params.limit,
        offset: params.offset,
      },
    });
    return parseAndMapResult(
      raw,
      RecordsListWireSchema,
      (w) => ({
        entityType: w.entity_type,
        totalCount: w.total_count,
        items: w.items.map((r) => ({
          entityType: r.entity_type,
          recordId: r.record_id,
          primaryKey: r.primary_key,
          secondaryKey: r.secondary_key,
          status: r.status,
          sourceSystem: r.source_system,
          correlationId: r.correlation_id,
          updatedAtUtc: r.updated_at_utc,
          summary: r.summary,
          attributes: r.attributes,
        })),
      }),
      'GET /api/v1/records',
      this.logger,
    );
  }

  public async getRecordDetail(
    entityType: ExplorerEntityTypeValue,
    recordId: string,
    signal?: AbortSignal,
  ): Promise<Result<RecordDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/records/${encodeURIComponent(entityType)}/${encodeURIComponent(recordId)}`,
      { signal },
    );
    return parseAndMapResult(
      raw,
      RecordDetailWireSchema,
      (w) => ({
        entityType: w.entity_type,
        recordId: w.record_id,
        displayTitle: w.display_title,
        status: w.status,
        correlationId: w.correlation_id,
        updatedAtUtc: w.updated_at_utc,
        normalizedFields: w.normalized_fields,
        rawPayload: w.raw_payload,
        stages: w.stages.map((s) => ({
          stageId: s.stage_id,
          stageNumber: s.stage_number,
          label: s.label,
          status: s.status,
          summary: s.summary,
          timestampUtc: s.timestamp_utc,
          replayStage: s.replay_stage,
          replayTargetType: s.replay_target_type,
          replayTargetId: s.replay_target_id,
          replayable: s.replayable,
          detail: s.detail,
        })),
        gemCrosswalk: w.gem_crosswalk.map((g) => ({
          id: g.id,
          entityType: g.entity_type,
          canonicalId: g.canonical_id,
          externalSystem: g.external_system,
          externalId: g.external_id,
          lastSyncedAtUtc: g.last_synced_at_utc,
        })),
        deliveries: w.deliveries.map((d) => ({
          id: d.id,
          targetSystem: d.target_system,
          transport: d.transport,
          status: d.status,
          attemptCount: d.attempt_count,
          httpStatusCode: d.http_status_code,
          externalAckId: d.external_ack_id,
          errorCode: d.error_code,
          errorDetail: d.error_detail,
          createdAtUtc: d.created_at_utc,
          deliveredAtUtc: d.delivered_at_utc,
        })),
        batches: w.batches.map((b) => ({
          id: b.id,
          hesVendor: b.hes_vendor,
          status: b.status,
          rawRowCount: b.raw_row_count,
          validRowCount: b.valid_row_count,
          quarantinedRowCount: b.quarantined_row_count,
          duplicateRowCount: b.duplicate_row_count,
          bronzeUri: b.bronze_uri,
          silverUri: b.silver_uri,
          quarantineUri: b.quarantine_uri,
          receivedAtUtc: b.received_at_utc,
        })),
        traces: w.traces.map((t) => ({
          traceId: t.trace_id,
          layer: t.layer,
          component: t.component,
          status: t.status,
          timestampUtc: t.timestamp_utc,
          latencyMs: t.latency_ms,
        })),
      }),
      'GET /api/v1/records/{entity_type}/{record_id}',
      this.logger,
    );
  }

  private mapConnectionSpec(w: {
    readonly id: string;
    readonly slug: string;
    readonly name: string;
    readonly category: ConnectionSpec['category'];
    readonly vendor: string;
    readonly protocol: ConnectionSpec['protocol'];
    readonly endpoint_url: string;
    readonly auth_type: ConnectionSpec['authType'];
    readonly secret_ref: string | null;
    readonly mtls_cert_path: string | null;
    readonly status: ConnectionSpec['status'];
    readonly public_config_json: Readonly<Record<string, unknown>>;
    readonly last_tested_at_utc: string | null;
    readonly last_test_status: ConnectionSpec['lastTestStatus'];
    readonly created_at_utc: string;
    readonly updated_at_utc: string;
  }): ConnectionSpec {
    return {
      id: w.id,
      slug: w.slug,
      name: w.name,
      category: w.category,
      vendor: w.vendor,
      protocol: w.protocol,
      endpointUrl: w.endpoint_url,
      authType: w.auth_type,
      secretRef: w.secret_ref,
      mtlsCertPath: w.mtls_cert_path,
      status: w.status,
      publicConfigJson: w.public_config_json,
      lastTestedAtUtc: w.last_tested_at_utc,
      lastTestStatus: w.last_test_status,
      createdAtUtc: w.created_at_utc,
      updatedAtUtc: w.updated_at_utc,
    };
  }

  private mapConnectionHealth(w: {
    readonly connection_id: string;
    readonly name: string;
    readonly vendor: string;
    readonly protocol: string;
    readonly endpoint_url: string;
    readonly reachable: boolean;
    readonly circuit_state: ConnectionHealthItem['circuitState'];
    readonly cert_status: ConnectionHealthItem['certStatus'];
    readonly cert_expires_at_utc: string | null;
    readonly cert_days_remaining: number | null;
    readonly cert_subject: string | null;
    readonly detail: string | null;
  }): ConnectionHealthItem {
    return {
      connectionId: w.connection_id,
      name: w.name,
      vendor: w.vendor,
      protocol: w.protocol,
      endpointUrl: w.endpoint_url,
      reachable: w.reachable,
      circuitState: w.circuit_state,
      certStatus: w.cert_status,
      certExpiresAtUtc: w.cert_expires_at_utc,
      certDaysRemaining: w.cert_days_remaining,
      certSubject: w.cert_subject,
      detail: w.detail,
    };
  }

  private mapConnectionEntity(w: {
    readonly id: string;
    readonly connection_id: string;
    readonly source_entity_name: string;
    readonly canonical_entity_type: ConnectionEntityConfig['canonicalEntityType'];
    readonly is_enabled: boolean;
    readonly sync_mode: ConnectionEntityConfig['syncMode'];
    readonly schedule_interval: string | null;
    readonly temporal_schedule_id: string | null;
    readonly webhook_secret_ref: string | null;
    readonly webhook_url: string;
    readonly entity_schema: Readonly<Record<string, unknown>>;
    readonly checkpoint_cursor: string | null;
    readonly total_records_synced: number;
    readonly last_synced_at_utc: string | null;
    readonly updated_at_utc: string;
  }): ConnectionEntityConfig {
    return {
      id: w.id,
      connectionId: w.connection_id,
      sourceEntityName: w.source_entity_name,
      canonicalEntityType: w.canonical_entity_type,
      isEnabled: w.is_enabled,
      syncMode: w.sync_mode,
      scheduleInterval: w.schedule_interval,
      temporalScheduleId: w.temporal_schedule_id,
      webhookSecretRef: w.webhook_secret_ref,
      webhookUrl: w.webhook_url,
      entitySchema: w.entity_schema,
      checkpointCursor: w.checkpoint_cursor,
      totalRecordsSynced: w.total_records_synced,
      lastSyncedAtUtc: w.last_synced_at_utc,
      updatedAtUtc: w.updated_at_utc,
    };
  }

  private mapSyncRun(w: {
    readonly id: string;
    readonly connection_entity_id: string;
    readonly trigger_type: SyncRun['triggerType'];
    readonly status: SyncRun['status'];
    readonly temporal_workflow_id: string | null;
    readonly correlation_id: string;
    readonly records_fetched: number;
    readonly records_synced: number;
    readonly records_failed: number;
    readonly error_detail: string | null;
    readonly started_at_utc: string;
    readonly completed_at_utc: string | null;
  }): SyncRun {
    return {
      id: w.id,
      connectionEntityId: w.connection_entity_id,
      triggerType: w.trigger_type,
      status: w.status,
      temporalWorkflowId: w.temporal_workflow_id,
      correlationId: w.correlation_id,
      recordsFetched: w.records_fetched,
      recordsSynced: w.records_synced,
      recordsFailed: w.records_failed,
      errorDetail: w.error_detail,
      startedAtUtc: w.started_at_utc,
      completedAtUtc: w.completed_at_utc,
    };
  }

  public async listConnectorCatalog(
    signal?: AbortSignal,
  ): Promise<Result<readonly ConnectorCatalogItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/connections/catalog', { signal });
    return parseAndMapResult(
      raw,
      ConnectorCatalogWireSchema,
      (w) =>
        w.items.map((item) => ({
          vendor: item.vendor,
          name: item.name,
          category: item.category,
          protocol: item.protocol,
          description: item.description,
          defaultAuthType: item.default_auth_type,
          supportsDiscovery: item.supports_discovery,
          supportsWebhooks: item.supports_webhooks,
          sampleEndpointUrl: item.sample_endpoint_url,
        })),
      'GET /api/v1/connections/catalog',
      this.logger,
    );
  }

  public async listConnections(
    signal?: AbortSignal,
  ): Promise<Result<readonly ActiveConnectionCard[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/connections', { signal });
    return parseAndMapResult(
      raw,
      ConnectionListWireSchema,
      (w) =>
        w.items.map((item) => ({
          connection: this.mapConnectionSpec(item.connection),
          entityCount: item.entity_count,
          enabledEntityCount: item.enabled_entity_count,
          totalRecordsSynced: item.total_records_synced,
          lastSyncedAtUtc: item.last_synced_at_utc,
          health: item.health ? this.mapConnectionHealth(item.health) : null,
        })),
      'GET /api/v1/connections',
      this.logger,
    );
  }

  public async getConnectionDetail(
    connectionId: string,
    signal?: AbortSignal,
  ): Promise<Result<ConnectionDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}`,
      { signal },
    );
    return parseAndMapResult(
      raw,
      ConnectionDetailWireSchema,
      (w) => ({
        connection: this.mapConnectionSpec(w.connection),
        entities: w.entities.map((e) => this.mapConnectionEntity(e)),
        recentRuns: w.recent_runs.map((r) => this.mapSyncRun(r)),
        health: w.health ? this.mapConnectionHealth(w.health) : null,
      }),
      'GET /api/v1/connections/{connection_id}',
      this.logger,
    );
  }

  public async createConnection(
    command: CreateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/connections', {
      slug: command.slug,
      name: command.name,
      category: command.category,
      vendor: command.vendor,
      protocol: command.protocol,
      endpoint_url: command.endpointUrl,
      auth_type: command.authType,
      secret_ref: command.secretRef ?? null,
      mtls_cert_path: command.mtlsCertPath ?? null,
      public_config_json: command.publicConfigJson ?? {},
    });
    return parseAndMapResult(
      raw,
      ConnectionSpecWireSchema,
      (w) => this.mapConnectionSpec(w),
      'POST /api/v1/connections',
      this.logger,
      201,
    );
  }

  public async updateConnection(
    command: UpdateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>> {
    const raw = await this.http.patch<unknown>(
      `/api/v1/connections/${encodeURIComponent(command.connectionId)}`,
      {
        name: command.name,
        endpoint_url: command.endpointUrl,
        auth_type: command.authType,
        secret_ref: command.secretRef,
        mtls_cert_path: command.mtlsCertPath,
        status: command.status,
        public_config_json: command.publicConfigJson,
      },
    );
    return parseAndMapResult(
      raw,
      ConnectionSpecWireSchema,
      (w) => this.mapConnectionSpec(w),
      'PATCH /api/v1/connections/{connection_id}',
      this.logger,
    );
  }

  public async deleteConnection(connectionId: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}`,
    );
    if (!raw.ok) {
      return raw;
    }
    return { ok: true, value: undefined };
  }

  public async testConnection(
    connectionId: string,
  ): Promise<Result<ConnectionTestResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/test`,
      {},
    );
    return parseAndMapResult(
      raw,
      ConnectionTestWireSchema,
      (w) => ({
        connection: this.mapConnectionSpec(w.connection),
        status: w.status,
        detail: w.detail,
        testedAtUtc: w.tested_at_utc,
      }),
      'POST /api/v1/connections/{connection_id}/test',
      this.logger,
    );
  }

  public async discoverConnectionEntities(
    connectionId: string,
  ): Promise<Result<readonly DiscoveredEntity[], ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/discover`,
      {},
    );
    return parseAndMapResult(
      raw,
      DiscoverEntitiesWireSchema,
      (w) =>
        w.items.map((item) => ({
          name: item.name,
          canonicalEntityType: item.canonical_entity_type,
          primaryKey: item.primary_key,
          description: item.description,
          fields: item.fields.map((f) => ({
            name: f.name,
            fieldType: f.field_type,
            nullable: f.nullable,
          })),
          alreadySelected: item.already_selected,
        })),
      'POST /api/v1/connections/{connection_id}/discover',
      this.logger,
    );
  }

  public async saveConnectionEntities(
    connectionId: string,
    entities: readonly SaveConnectionEntityInput[],
  ): Promise<Result<readonly ConnectionEntityConfig[], ApiProblem>> {
    const raw = await this.http.put<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities`,
      {
        entities: entities.map((e) => ({
          source_entity_name: e.sourceEntityName,
          canonical_entity_type: e.canonicalEntityType,
          is_enabled: e.isEnabled,
          sync_mode: e.syncMode,
          schedule_interval: e.scheduleInterval ?? null,
          webhook_secret_ref: e.webhookSecretRef ?? null,
          entity_schema: e.entitySchema ?? null,
        })),
      },
    );
    return parseAndMapResult(
      raw,
      ConnectionEntitiesWireSchema,
      (w) => w.items.map((e) => this.mapConnectionEntity(e)),
      'PUT /api/v1/connections/{connection_id}/entities',
      this.logger,
    );
  }

  public async triggerEntitySync(
    connectionId: string,
    entityId: string,
  ): Promise<Result<SyncRun, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/sync`,
      {},
    );
    return parseAndMapResult(
      raw,
      SyncRunWireSchema,
      (w) => this.mapSyncRun(w),
      'POST /api/v1/connections/{connection_id}/entities/{entity_id}/sync',
      this.logger,
      202,
    );
  }

  public async resetEntityCheckpoint(
    connectionId: string,
    entityId: string,
    reason: string,
  ): Promise<Result<ConnectionEntityConfig, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/reset-checkpoint`,
      { reason },
    );
    return parseAndMapResult(
      raw,
      ConnectionEntityWireSchema,
      (w) => this.mapConnectionEntity(w),
      'POST /api/v1/connections/{connection_id}/entities/{entity_id}/reset-checkpoint',
      this.logger,
    );
  }

  public async listConnectionRuns(
    connectionId: string,
    signal?: AbortSignal,
  ): Promise<Result<readonly SyncRun[], ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/runs`,
      { signal },
    );
    return parseAndMapResult(
      raw,
      SyncRunsListWireSchema,
      (w) => w.items.map((r) => this.mapSyncRun(r)),
      'GET /api/v1/connections/{connection_id}/runs',
      this.logger,
    );
  }

  public async listWorkflows(
    params?: ListWorkflowsParams,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowExecutionPage, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/workflows', {
      signal,
      params: {
        status: params?.status,
        workflow_type: params?.workflowType,
        task_queue: params?.taskQueue,
        workflow_id_prefix: params?.workflowIdPrefix,
        page_size: params?.pageSize,
        next_page_token: params?.nextPageToken,
      },
    });
    return parseAndMapResult(
      raw,
      WorkflowListWireSchema,
      (w) => ({
        items: w.items.map((item) => ({
          workflowId: item.workflow_id,
          runId: item.run_id,
          workflowType: item.workflow_type,
          status: item.status,
          taskQueue: item.task_queue,
          startTimeUtc: item.start_time_utc,
          closeTimeUtc: item.close_time_utc,
          executionDurationMs: item.execution_duration_ms,
          historyLength: item.history_length,
        })),
        nextPageToken: w.next_page_token,
      }),
      'GET /api/v1/workflows',
      this.logger,
    );
  }

  private encodePathSegments(raw: string): string {
    return raw
      .split('/')
      .map((segment) => {
        if (segment === '.') return '%2E';
        if (segment === '..') return '%2E%2E';
        return encodeURIComponent(segment);
      })
      .join('/');
  }

  public async getWorkflowDetail(
    workflowId: string,
    runId?: string,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowExecutionDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/workflows/${this.encodePathSegments(workflowId)}`,
      {
        signal,
        params: { run_id: runId },
      },
    );
    return parseAndMapResult(
      raw,
      WorkflowDetailWireSchema,
      (w) => ({
        summary: {
          workflowId: w.summary.workflow_id,
          runId: w.summary.run_id,
          workflowType: w.summary.workflow_type,
          status: w.summary.status,
          taskQueue: w.summary.task_queue,
          startTimeUtc: w.summary.start_time_utc,
          closeTimeUtc: w.summary.close_time_utc,
          executionDurationMs: w.summary.execution_duration_ms,
          historyLength: w.summary.history_length,
        },
        steps: w.steps.map((s) => ({
          eventId: s.event_id,
          stepKind: s.step_kind,
          name: s.name,
          status: s.status,
          attempt: s.attempt,
          timestampUtc: s.timestamp_utc,
          durationMs: s.duration_ms,
          errorMessage: s.error_message,
        })),
        historyTruncated: w.history_truncated,
        totalHistoryLength: w.total_history_length,
      }),
      'GET /api/v1/workflows/{workflow_id}',
      this.logger,
    );
  }

  public async cancelWorkflow(
    workflowId: string,
    reason: string,
    runId?: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/workflows/${this.encodePathSegments(workflowId)}/cancel`,
      { reason, run_id: runId ?? null },
    );
    return parseAndMapResult(
      raw,
      WorkflowActionWireSchema,
      (w) => ({
        status: w.status,
        resourceId: w.resource_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/workflows/{workflow_id}/cancel',
      this.logger,
    );
  }

  public async terminateWorkflow(
    workflowId: string,
    reason: string,
    runId?: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/workflows/${this.encodePathSegments(workflowId)}/terminate`,
      { reason, run_id: runId ?? null },
    );
    return parseAndMapResult(
      raw,
      WorkflowActionWireSchema,
      (w) => ({
        status: w.status,
        resourceId: w.resource_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/workflows/{workflow_id}/terminate',
      this.logger,
    );
  }

  public async listWorkflowSchedules(
    params?: ListSchedulesParams,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowSchedulePage, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/workflows/schedules', {
      signal,
      params: {
        page_size: params?.pageSize,
        next_page_token: params?.nextPageToken,
      },
    });
    return parseAndMapResult(
      raw,
      ScheduleListWireSchema,
      (w) => ({
        items: w.items.map((item) => ({
          scheduleId: item.schedule_id,
          workflowType: item.workflow_type,
          paused: item.paused,
          notes: item.notes,
          cadenceLabel: item.cadence_label,
          nextActionUtc: item.next_action_utc,
          recentActionCount: item.recent_action_count,
        })),
        nextPageToken: w.next_page_token,
      }),
      'GET /api/v1/workflows/schedules',
      this.logger,
    );
  }

  public async pauseSchedule(
    scheduleId: string,
    reason: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/workflows/schedules/${this.encodePathSegments(scheduleId)}/pause`,
      { reason },
    );
    return parseAndMapResult(
      raw,
      WorkflowActionWireSchema,
      (w) => ({
        status: w.status,
        resourceId: w.resource_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/workflows/schedules/{schedule_id}/pause',
      this.logger,
    );
  }

  public async unpauseSchedule(
    scheduleId: string,
    reason: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/workflows/schedules/${this.encodePathSegments(scheduleId)}/unpause`,
      { reason },
    );
    return parseAndMapResult(
      raw,
      WorkflowActionWireSchema,
      (w) => ({
        status: w.status,
        resourceId: w.resource_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/workflows/schedules/{schedule_id}/unpause',
      this.logger,
    );
  }

  public async triggerSchedule(
    scheduleId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/workflows/schedules/${this.encodePathSegments(scheduleId)}/trigger`,
      {},
    );
    return parseAndMapResult(
      raw,
      WorkflowActionWireSchema,
      (w) => ({
        status: w.status,
        resourceId: w.resource_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/workflows/schedules/{schedule_id}/trigger',
      this.logger,
    );
  }

  public async listNotificationInbox(
    params?: ListNotificationInboxParams,
    signal?: AbortSignal,
  ): Promise<Result<NotificationInboxPage, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/notifications/inbox', {
      signal,
      params: {
        severity: params?.severity,
        category: params?.category,
        unread_only: params?.unreadOnly,
        search: params?.search,
        limit: params?.limit,
        offset: params?.offset,
      },
    });
    return parseAndMapResult(
      raw,
      NotificationInboxListWireSchema,
      (w) => ({
        items: w.items.map((item) => ({
          id: item.id,
          eventType: item.event_type,
          category: item.category,
          severity: item.severity,
          title: item.title,
          body: item.body,
          dedupKey: item.dedup_key,
          sourceService: item.source_service,
          correlationId: item.correlation_id,
          deepLinkPath: item.deep_link_path,
          suppressedCount: item.suppressed_count,
          createdAt: item.created_at,
          isRead: item.is_read,
          readAt: item.read_at,
          acknowledgedAt: item.acknowledged_at,
        })),
        total: w.total,
        unreadCount: w.unread_count,
      }),
      'GET /api/v1/notifications/inbox',
      this.logger,
    );
  }

  public async getNotificationUnreadCount(
    signal?: AbortSignal,
  ): Promise<Result<number, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/notifications/unread-count', { signal });
    return parseAndMapResult(
      raw,
      NotificationUnreadCountWireSchema,
      (w) => w.unread_count,
      'GET /api/v1/notifications/unread-count',
      this.logger,
    );
  }

  public async markNotificationRead(notificationId: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/notifications/${encodeURIComponent(notificationId)}/read`,
      {},
    );
    if (!raw.ok) {
      return raw;
    }
    return { ok: true, value: undefined };
  }

  public async markAllNotificationsRead(): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/notifications/read-all', {});
    if (!raw.ok) {
      return raw;
    }
    return { ok: true, value: undefined };
  }

  public async acknowledgeNotification(notificationId: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/notifications/${encodeURIComponent(notificationId)}/acknowledge`,
      {},
    );
    if (!raw.ok) {
      return raw;
    }
    return { ok: true, value: undefined };
  }

  public async listNotificationDeliveries(
    params?: ListNotificationDeliveriesParams,
    signal?: AbortSignal,
  ): Promise<Result<NotificationDeliveriesPage, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/notifications/deliveries', {
      signal,
      params: {
        status: params?.status,
        channel: params?.channel,
        notification_id: params?.notificationId,
        limit: params?.limit,
        offset: params?.offset,
      },
    });
    return parseAndMapResult(
      raw,
      NotificationDeliveryListWireSchema,
      (w) => ({
        items: w.items.map((d) => ({
          id: d.id,
          notificationId: d.notification_id,
          routeId: d.route_id,
          routeName: d.route_name,
          channel: d.channel,
          status: d.status,
          attemptCount: d.attempt_count,
          httpStatus: d.http_status,
          errorCode: d.error_code,
          errorMessage: d.error_message,
          externalMessageId: d.external_message_id,
          lastAttemptAt: d.last_attempt_at,
          deliveredAt: d.delivered_at,
          createdAt: d.created_at,
        })),
        total: w.total,
      }),
      'GET /api/v1/notifications/deliveries',
      this.logger,
    );
  }

  public async retryNotificationDelivery(
    deliveryId: string,
    reason: string,
  ): Promise<Result<RetryNotificationDeliveryResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/notifications/deliveries/${encodeURIComponent(deliveryId)}/retry`,
      { reason },
    );
    return parseAndMapResult(
      raw,
      RetryNotificationDeliveryWireSchema,
      (w) => ({
        deliveryId: w.delivery_id,
        workflowId: w.workflow_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/notifications/deliveries/{delivery_id}/retry',
      this.logger,
      202,
    );
  }

  public async listNotificationRoutes(
    signal?: AbortSignal,
  ): Promise<Result<readonly NotificationRouteItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/notifications/routes', { signal });
    return parseAndMapResult(
      raw,
      NotificationRouteListWireSchema,
      (w) =>
        w.items.map((r) => ({
          id: r.id,
          name: r.name,
          eventType: r.event_type,
          channel: r.channel,
          minSeverity: r.min_severity,
          targetAudiences: r.target_audiences,
          endpointUrl: r.endpoint_url,
          secretRef: r.secret_ref,
          hasSecretRef: r.has_secret_ref,
          channelConfig: r.channel_config,
          cooldownSeconds: r.cooldown_seconds,
          nonSuppressible: r.non_suppressible,
          enabled: r.enabled,
          createdAt: r.created_at,
          updatedAt: r.updated_at,
        })),
      'GET /api/v1/notifications/routes',
      this.logger,
    );
  }

  public async upsertNotificationRoute(
    command: UpsertNotificationRouteCommand,
  ): Promise<Result<NotificationRouteItem, ApiProblem>> {
    const payload = {
      name: command.name,
      event_type: command.eventType,
      channel: command.channel,
      min_severity: command.minSeverity,
      target_audiences: command.targetAudiences ? [...command.targetAudiences] : ['*'],
      endpoint_url: command.endpointUrl ?? null,
      secret_ref: command.secretRef ?? null,
      channel_config: command.channelConfig ?? {},
      cooldown_seconds: command.cooldownSeconds ?? 900,
      non_suppressible: command.nonSuppressible ?? false,
      enabled: command.enabled ?? true,
    };
    const raw = command.routeId
      ? await this.http.put<unknown>(
          `/api/v1/notifications/routes/${encodeURIComponent(command.routeId)}`,
          payload,
        )
      : await this.http.post<unknown>('/api/v1/notifications/routes', payload);
    return parseAndMapResult(
      raw,
      NotificationRouteWireSchema,
      (r) => ({
        id: r.id,
        name: r.name,
        eventType: r.event_type,
        channel: r.channel,
        minSeverity: r.min_severity,
        targetAudiences: r.target_audiences,
        endpointUrl: r.endpoint_url,
        secretRef: r.secret_ref,
        hasSecretRef: r.has_secret_ref,
        channelConfig: r.channel_config,
        cooldownSeconds: r.cooldown_seconds,
        nonSuppressible: r.non_suppressible,
        enabled: r.enabled,
        createdAt: r.created_at,
        updatedAt: r.updated_at,
      }),
      command.routeId ? 'PUT /api/v1/notifications/routes/{route_id}' : 'POST /api/v1/notifications/routes',
      this.logger,
      command.routeId ? 200 : 201,
    );
  }

  public async deleteNotificationRoute(routeId: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/notifications/routes/${encodeURIComponent(routeId)}`,
    );
    if (!raw.ok) {
      return raw;
    }
    return { ok: true, value: undefined };
  }

  public async sendTestNotification(input: {
    readonly eventType: string;
    readonly severity: NotificationSeverityValue;
    readonly title: string;
    readonly summary: string;
  }): Promise<Result<SendTestNotificationResult, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/notifications/test', {
      event_type: input.eventType,
      severity: input.severity,
      title: input.title,
      summary: input.summary,
    });
    return parseAndMapResult(
      raw,
      SendTestNotificationWireSchema,
      (w) => ({
        workflowId: w.workflow_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/notifications/test',
      this.logger,
      202,
    );
  }

  public async listNotificationPreferences(
    signal?: AbortSignal,
  ): Promise<Result<readonly NotificationPreferenceItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/notifications/preferences', { signal });
    return parseAndMapResult(
      raw,
      NotificationPreferenceListWireSchema,
      (w) =>
        w.items.map((p) => ({
          eventType: p.event_type,
          channel: p.channel,
          enabled: p.enabled,
          updatedAt: p.updated_at,
        })),
      'GET /api/v1/notifications/preferences',
      this.logger,
    );
  }

  public async updateNotificationPreference(input: {
    readonly eventType: string;
    readonly channel: NotificationChannelValue;
    readonly enabled: boolean;
  }): Promise<Result<NotificationPreferenceItem, ApiProblem>> {
    const raw = await this.http.put<unknown>('/api/v1/notifications/preferences', {
      event_type: input.eventType,
      channel: input.channel,
      enabled: input.enabled,
    });
    return parseAndMapResult(
      raw,
      NotificationPreferenceWireSchema,
      (p) => ({
        eventType: p.event_type,
        channel: p.channel,
        enabled: p.enabled,
        updatedAt: p.updated_at,
      }),
      'PUT /api/v1/notifications/preferences',
      this.logger,
    );
  }
}
