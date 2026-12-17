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
  CreateCalendarEventCommand,
  CreateConnectionCommand,
  CreatePolicyCommand,
  CreateWebhookEndpointCommand,
  CreateWebhookEventRouteCommand,
  DataEntityCatalogItem,
  DataEntityColumn,
  DataEntityRecordDetail,
  DataEntityRecordsPage,
  DataRecordRawEventLineage,
  DeliveryLedgerDetail,
  DeliveryLedgerItem,
  DeliveryReplayResult,
  DiscoveredEntity,
  ExtractionJob,
  ExtractionJobDetail,
  HealthOverview,
  LineageDeliverySummary,
  LineageSearchResult,
  NotificationChannelValue,
  NotificationDeliveriesPage,
  NotificationInboxPage,
  NotificationPreferenceItem,
  NotificationRouteItem,
  NotificationSeverityValue,
  OpsPage,
  OrphanQualityReport,
  PipelineSummary,
  PolicyRecord,
  PolicyTypeDescriptor,
  QuarantinePage,
  RawSnippet,
  ReplayExecuteCommand,
  ReplayExecuteResult,
  ReplayPreviewRequest,
  ReplayPreviewResult,
  ReprocessQuarantineResult,
  RetryNotificationDeliveryResult,
  RotateWebhookSecretCommand,
  SaveConnectionEntityInput,
  SendTestNotificationResult,
  SliceReplayResult,
  StopEntitySyncResult,
  SyncRun,
  SyncStrategyValue,
  UpdateConnectionCommand,
  UpdatePolicyCommand,
  UpdateWebhookEndpointCommand,
  UpsertNotificationRouteCommand,
  UtilityCalendarEvent,
  WebhookEndpoint,
  WebhookEventRoute,
  WorkflowActionResult,
  WorkflowCatalogItem,
  WorkflowExecutionDetail,
  WorkflowExecutionPage,
  WorkflowSchedulePage,
} from '../../domain';
import type {
  GetRawSnippetParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListCalendarEventsParams,
  ListConnectionEntityRecordsParams,
  ListDeliveriesParams,
  ListEntityRecordsParams,
  ListExtractionsParams,
  ListNotificationDeliveriesParams,
  ListNotificationInboxParams,
  ListPoliciesParams,
  ListQuarantineParams,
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
  ConnectionSpecWireSchema,
  ConnectionTestWireSchema,
  ConnectorCatalogWireSchema,
  DataEntitiesCatalogWireSchema,
  DataEntityRecordDetailWireSchema,
  DataEntityRecordsWireSchema,
  DeleteCalendarEventWireSchema,
  DeletePolicyWireSchema,
  DeliveriesListWireSchema,
  DeliveryDetailWireSchema,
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
  WorkflowCatalogListWireSchema,
  WorkflowDetailWireSchema,
  WorkflowListWireSchema,
  ExtractionsListWireSchema,
  HealthOverviewWireSchema,
  LineageSearchWireSchema,
  OrphanQualityWireSchema,
  PipelinesListWireSchema,
  PolicyListWireSchema,
  PolicyTypeListWireSchema,
  PolicyTypeWireSchema,
  PolicyWireSchema,
  QuarantinePageWireSchema,
  RawSnippetWireSchema,
  ReplayExecuteWireSchema,
  ReplayPreviewWireSchema,
  ReprocessQuarantineWireSchema,
  SliceReplayWireSchema,
  StopEntitySyncWireSchema,
  SyncRunsListWireSchema,
  SyncRunWireSchema,
  UtilityCalendarEventListWireSchema,
  UtilityCalendarEventWireSchema,
  WebhookEndpointListWireSchema,
  WebhookEndpointWireSchema,
  WebhookEventRouteWireSchema,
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

  public async getDeliveryDetail(
    deliveryId: string,
    signal?: AbortSignal,
  ): Promise<Result<DeliveryLedgerDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/deliveries/${encodeURIComponent(deliveryId)}`,
      { signal },
    );
    return parseAndMapResult(
      raw,
      DeliveryDetailWireSchema,
      (d) => ({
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
        updatedAtUtc: d.updated_at_utc ?? null,
        deliveredAtUtc: d.delivered_at_utc,
        requestPayloadJson: d.request_payload_json ?? null,
        responsePayloadJson: d.response_payload_json ?? null,
        workflowId: d.workflow_id ?? null,
      }),
      'GET /api/v1/deliveries/{delivery_id}',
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
        meterEventIds: w.meter_event_ids,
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

  private mapColumnSchema(c: {
    readonly key: string;
    readonly label: string;
    readonly data_type: string;
    readonly primary: boolean;
    readonly pii: boolean;
    readonly filterable: boolean;
    readonly sortable: boolean;
    readonly hidden_by_default: boolean;
  }): DataEntityColumn {
    return {
      key: c.key,
      label: c.label,
      dataType: c.data_type,
      primary: c.primary,
      pii: c.pii,
      filterable: c.filterable,
      sortable: c.sortable,
      hiddenByDefault: c.hidden_by_default,
    };
  }

  public async listDataEntities(
    signal?: AbortSignal,
  ): Promise<Result<readonly DataEntityCatalogItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/data/entities', { signal });
    return parseAndMapResult(
      raw,
      DataEntitiesCatalogWireSchema,
      (w) =>
        w.entities.map((e) => ({
          entityKey: e.entity_key,
          label: e.label,
          canonicalEntityType: e.canonical_entity_type,
          primaryKey: e.primary_key,
          storageTier: e.storage_tier,
          piiProtected: e.pii_protected,
          totalCount: e.total_count,
          columns: e.columns.map((c) => this.mapColumnSchema(c)),
        })),
      'GET /api/v1/data/entities',
      this.logger,
    );
  }

  private parseEntityRecordsResponse(
    raw: Result<unknown, ApiProblem>,
    endpoint: string,
  ): Result<DataEntityRecordsPage, ApiProblem> {
    return parseAndMapResult(
      raw,
      DataEntityRecordsWireSchema,
      (w) => ({
        entityKey: w.entity_key,
        label: w.label,
        totalCount: w.total_count,
        limit: w.limit,
        offset: w.offset,
        piiMasked: w.pii_masked,
        columns: w.columns.map((c) => this.mapColumnSchema(c)),
        rows: w.rows,
      }),
      endpoint,
      this.logger,
    );
  }

  private mapRawEventLineage(
    r: {
      readonly id: string;
      readonly source_system: string;
      readonly event_type: string;
      readonly status: string;
      readonly payload_sha256: string;
      readonly payload_bytes: number;
      readonly bronze_uri: string | null;
      readonly correlation_id?: string | null;
      readonly http_status_code?: number | null;
      readonly request_payload_json?: Readonly<Record<string, unknown>> | null;
      readonly response_payload_json?: Readonly<Record<string, unknown>> | null;
      readonly received_at_utc: string;
      readonly processed_at_utc?: string | null;
    },
  ): DataRecordRawEventLineage {
    return {
      id: r.id,
      sourceSystem: r.source_system,
      eventType: r.event_type,
      status: r.status,
      payloadSha256: r.payload_sha256,
      payloadBytes: r.payload_bytes,
      bronzeUri: r.bronze_uri,
      correlationId: r.correlation_id ?? null,
      httpStatusCode: r.http_status_code ?? null,
      requestPayloadJson: r.request_payload_json ?? null,
      responsePayloadJson: r.response_payload_json ?? null,
      receivedAtUtc: r.received_at_utc,
      processedAtUtc: r.processed_at_utc ?? null,
    };
  }

  private mapLineageDelivery(
    d: {
      readonly id: string;
      readonly target_system: string;
      readonly transport: string;
      readonly status: LineageDeliverySummary['status'];
      readonly external_ack_id: string | null;
      readonly http_status_code: number | null;
      readonly error_code: string | null;
      readonly idempotency_key?: string | null;
      readonly source_ref_type?: string | null;
      readonly source_ref_id?: string | null;
      readonly correlation_id?: string | null;
      readonly attempt_count?: number | null;
      readonly record_count?: number | null;
      readonly payload_sha256?: string | null;
      readonly error_detail?: string | null;
      readonly outbound_payload_uri?: string | null;
      readonly request_payload_json?: Readonly<Record<string, unknown>> | null;
      readonly response_payload_json?: Readonly<Record<string, unknown>> | null;
      readonly created_at_utc?: string | null;
      readonly delivered_at_utc?: string | null;
    },
  ): LineageDeliverySummary {
    return {
      id: d.id,
      targetSystem: d.target_system,
      transport: d.transport,
      status: d.status,
      externalAckId: d.external_ack_id,
      httpStatusCode: d.http_status_code,
      errorCode: d.error_code,
      idempotencyKey: d.idempotency_key ?? null,
      sourceRefType: d.source_ref_type ?? null,
      sourceRefId: d.source_ref_id ?? null,
      correlationId: d.correlation_id ?? null,
      attemptCount: d.attempt_count ?? null,
      recordCount: d.record_count ?? null,
      payloadSha256: d.payload_sha256 ?? null,
      errorDetail: d.error_detail ?? null,
      outboundPayloadUri: d.outbound_payload_uri ?? null,
      requestPayloadJson: d.request_payload_json ?? null,
      responsePayloadJson: d.response_payload_json ?? null,
      createdAtUtc: d.created_at_utc ?? null,
      deliveredAtUtc: d.delivered_at_utc ?? null,
    };
  }

  private parseEntityRecordDetailResponse(
    raw: Result<unknown, ApiProblem>,
    endpoint: string,
  ): Result<DataEntityRecordDetail, ApiProblem> {
    return parseAndMapResult(
      raw,
      DataEntityRecordDetailWireSchema,
      (w) => ({
        entityKey: w.entity_key,
        recordId: w.record_id,
        piiMasked: w.pii_masked,
        columns: w.columns.map((c) => this.mapColumnSchema(c)),
        data: w.data,
        lineage: {
          meterSerial: w.lineage.meter_serial ?? null,
          servicePointCode: w.lineage.service_point_code,
          accountNumber: w.lineage.account_number,
          premiseCode: w.lineage.premise_code,
          hesVendor: w.lineage.hes_vendor,
          hesEndpointKey: w.lineage.hes_endpoint_key,
          hesDeviceId: w.lineage.hes_device_id,
          substationId: w.lineage.substation_id,
          feederId: w.lineage.feeder_id,
          transformerId: w.lineage.transformer_id,
          rawEvent: w.lineage.raw_event ? this.mapRawEventLineage(w.lineage.raw_event) : null,
          batches: w.lineage.batches.map((b) => ({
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
          deliveries: w.lineage.deliveries.map((d) => this.mapLineageDelivery(d)),
          gemEntries: w.lineage.gem_entries.map((g) => ({
            externalSystem: g.external_system,
            externalId: g.external_id,
            entityType: g.entity_type,
          })),
          traces: w.lineage.traces.map((t) => ({
            traceId: t.trace_id,
            parentTraceId: t.parent_trace_id,
            originalTraceId: t.original_trace_id,
            correlationId: t.correlation_id,
            status: t.status,
            primaryLayer: t.primary_layer,
            replayCount: t.replay_count,
            createdAt: t.created_at,
          })),
          workflowId: w.lineage.workflow_id ?? null,
        },
      }),
      endpoint,
      this.logger,
    );
  }

  public async listDataEntityRecords(
    params: ListEntityRecordsParams,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/data/entities/${encodeURIComponent(params.entityKey)}/records`,
      {
        signal,
        params: {
          q: params.query,
          connection_id: params.connectionId,
          status: params.status,
          batch_id: params.batchId,
          obis_code: params.obisCode,
          limit: params.limit,
          offset: params.offset,
        },
      },
    );
    return this.parseEntityRecordsResponse(raw, 'GET /api/v1/data/entities/{entity_key}/records');
  }

  public async getDataEntityRecordDetail(
    entityKey: string,
    recordId: string,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/data/entities/${encodeURIComponent(entityKey)}/records/${encodeURIComponent(recordId)}`,
      { signal },
    );
    return this.parseEntityRecordDetailResponse(
      raw,
      'GET /api/v1/data/entities/{entity_key}/records/{record_id}',
    );
  }

  public async getOrphanQualityReport(
    signal?: AbortSignal,
  ): Promise<Result<OrphanQualityReport, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/data/quality/orphans', { signal });
    return parseAndMapResult(
      raw,
      OrphanQualityWireSchema,
      (w) => ({
        totalOrphanCount: w.total_orphan_count,
        checks: w.checks.map((c) => ({
          checkKey: c.check_key,
          label: c.label,
          sourceEntityKey: c.source_entity_key,
          targetEntityKey: c.target_entity_key,
          orphanCount: c.orphan_count,
          sampleKeys: c.sample_keys,
        })),
      }),
      'GET /api/v1/data/quality/orphans',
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
    readonly sync_strategy: ConnectionEntityConfig['syncStrategy'];
    readonly sync_from: ConnectionEntityConfig['syncFrom'];
    readonly sync_from_at_utc: string | null;
    readonly schedule_interval: string | null;
    readonly temporal_schedule_id: string | null;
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
      syncStrategy: w.sync_strategy,
      syncFrom: w.sync_from,
      syncFromAtUtc: w.sync_from_at_utc,
      scheduleInterval: w.schedule_interval,
      temporalScheduleId: w.temporal_schedule_id,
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
    readonly sync_strategy: SyncRun['syncStrategy'];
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
      syncStrategy: w.sync_strategy,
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
          sync_strategy: e.syncStrategy,
          sync_from: e.syncFrom,
          sync_from_at_utc: e.syncFromAtUtc,
          schedule_interval: e.scheduleInterval ?? null,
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
    syncStrategy?: SyncStrategyValue,
  ): Promise<Result<SyncRun, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/sync`,
      syncStrategy ? { sync_strategy: syncStrategy } : {},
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

  public async stopEntitySync(
    connectionId: string,
    entityId: string,
    clearSchedule = true,
  ): Promise<Result<StopEntitySyncResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/stop`,
      { clear_schedule: clearSchedule },
    );
    return parseAndMapResult(
      raw,
      StopEntitySyncWireSchema,
      (w) => ({
        entity: this.mapConnectionEntity(w.entity),
        canceledRunIds: w.canceled_run_ids,
        scheduleCleared: w.schedule_cleared,
      }),
      'POST /api/v1/connections/{connection_id}/entities/{entity_id}/stop',
      this.logger,
    );
  }

  public async removeConnectionEntity(
    connectionId: string,
    entityId: string,
  ): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}`,
    );
    if (!raw.ok) {
      return raw;
    }
    return { ok: true, value: undefined };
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

  public async listEntityRuns(
    connectionId: string,
    entityId: string,
    signal?: AbortSignal,
  ): Promise<Result<readonly SyncRun[], ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/runs`,
      { signal },
    );
    return parseAndMapResult(
      raw,
      SyncRunsListWireSchema,
      (w) => w.items.map((r) => this.mapSyncRun(r)),
      'GET /api/v1/connections/{connection_id}/entities/{entity_id}/runs',
      this.logger,
    );
  }

  public async listConnectionEntityRecords(
    params: ListConnectionEntityRecordsParams,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/connections/${encodeURIComponent(params.connectionId)}/entities/${encodeURIComponent(params.entityId)}/records`,
      {
        signal,
        params: {
          q: params.query,
          status: params.status,
          batch_id: params.batchId,
          obis_code: params.obisCode,
          limit: params.limit,
          offset: params.offset,
        },
      },
    );
    return this.parseEntityRecordsResponse(
      raw,
      'GET /api/v1/connections/{connection_id}/entities/{entity_id}/records',
    );
  }

  public async getConnectionEntityRecordDetail(
    connectionId: string,
    entityId: string,
    recordId: string,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/records/${encodeURIComponent(recordId)}`,
      { signal },
    );
    return this.parseEntityRecordDetailResponse(
      raw,
      'GET /api/v1/connections/{connection_id}/entities/{entity_id}/records/{record_id}',
    );
  }

  public async listWorkflowCatalog(
    signal?: AbortSignal,
  ): Promise<Result<readonly WorkflowCatalogItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/workflows/catalog', { signal });
    return parseAndMapResult(
      raw,
      WorkflowCatalogListWireSchema,
      (w) =>
        w.items.map((item) => ({
          workflowType: item.workflow_type,
          displayName: item.display_name,
          category: item.category,
          triggerKind: item.trigger_kind,
          taskQueue: item.task_queue,
          description: item.description,
          latestRunId: item.latest_run_id ?? null,
          latestRunStatus: item.latest_run_status ?? null,
          latestRunStartedAtUtc: item.latest_run_started_at_utc ?? null,
        })),
      'GET /api/v1/workflows/catalog',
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
        category: params?.category,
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
          displayName: item.display_name,
          category: item.category,
          triggerLabel: item.trigger_label,
          targetSummary: item.target_summary ?? null,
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
          displayName: w.summary.display_name,
          category: w.summary.category,
          triggerLabel: w.summary.trigger_label,
          targetSummary: w.summary.target_summary ?? null,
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
        correlationId: w.correlation_id ?? null,
        rawEvent: w.raw_event ? this.mapRawEventLineage(w.raw_event) : null,
        deliveries: (w.deliveries ?? []).map((d) => this.mapLineageDelivery(d)),
        batchRecords: (w.batch_records ?? []).map((rec) => ({
          entityKey: rec.entity_key,
          recordId: rec.record_id,
          displayKey: rec.display_key,
          meterSerial: rec.meter_serial ?? null,
          summary: rec.summary ?? null,
          status: rec.status ?? null,
          deliveryStatus: rec.delivery_status ?? null,
        })),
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
          displayName: item.display_name,
          category: item.category,
          targetSummary: item.target_summary ?? null,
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

  private mapPolicyType(
    w: ReturnType<typeof PolicyTypeWireSchema.parse>,
  ): PolicyTypeDescriptor {
    return {
      policyType: w.policy_type,
      displayName: w.display_name,
      description: w.description,
      category: w.category,
      defaultConfig: w.default_config,
      fields: w.fields.map((f) => ({
        key: f.key,
        label: f.label,
        fieldType: f.field_type,
        section: f.section,
        description: f.description,
        required: f.required,
        defaultValue: f.default_value,
        minValue: f.min_value,
        maxValue: f.max_value,
        placeholder: f.placeholder,
        options: f.options,
      })),
    };
  }

  private mapPolicyRecord(w: ReturnType<typeof PolicyWireSchema.parse>): PolicyRecord {
    return {
      id: w.id,
      policyKey: w.policy_key,
      name: w.name,
      policyType: w.policy_type,
      description: w.description,
      scopeJson: w.scope_json,
      configJson: w.config_json,
      version: w.version,
      isActive: w.is_active,
      updatedBy: w.updated_by,
      createdAtUtc: w.created_at_utc,
      updatedAtUtc: w.updated_at_utc,
    };
  }

  private mapCalendarEvent(
    ev: ReturnType<typeof UtilityCalendarEventWireSchema.parse>,
  ): UtilityCalendarEvent {
    return {
      id: ev.id,
      eventDate: ev.event_date,
      kind: ev.kind,
      name: ev.name,
      scopeFeederId: ev.scope_feeder_id,
      isActive: ev.is_active,
      createdAtUtc: ev.created_at_utc,
    };
  }

  private mapWebhookRoute(
    r: ReturnType<typeof WebhookEventRouteWireSchema.parse>,
  ): WebhookEventRoute {
    return {
      id: r.id,
      endpointId: r.endpoint_id,
      eventPattern: r.event_pattern,
      payloadSemantic: r.payload_semantic,
      dispatchMode: r.dispatch_mode,
      targetRef: r.target_ref,
      correlationKeyPath: r.correlation_key_path,
      priority: r.priority,
      isActive: r.is_active,
      createdAtUtc: r.created_at_utc,
    };
  }

  private mapWebhookEndpoint(
    ep: ReturnType<typeof WebhookEndpointWireSchema.parse>,
  ): WebhookEndpoint {
    return {
      id: ep.id,
      endpointSlug: ep.endpoint_slug,
      ingressPath: ep.ingress_path,
      name: ep.name,
      description: ep.description,
      verificationStrategy: ep.verification_strategy,
      primarySecretRef: ep.primary_secret_ref,
      secondarySecretRef: ep.secondary_secret_ref,
      allowedMtlsSubject: ep.allowed_mtls_subject,
      secretRotatedAtUtc: ep.secret_rotated_at_utc,
      boundConnectionId: ep.bound_connection_id,
      isActive: ep.is_active,
      eventRoutes: ep.event_routes.map((r) => this.mapWebhookRoute(r)),
      createdAtUtc: ep.created_at_utc,
      updatedAtUtc: ep.updated_at_utc,
    };
  }

  public async listPolicyTypes(
    signal?: AbortSignal,
  ): Promise<Result<readonly PolicyTypeDescriptor[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/policies/types', { signal });
    return parseAndMapResult(
      raw,
      PolicyTypeListWireSchema,
      (w) => w.items.map((t) => this.mapPolicyType(t)),
      'GET /api/v1/policies/types',
      this.logger,
    );
  }

  public async listPolicies(
    params?: ListPoliciesParams,
    signal?: AbortSignal,
  ): Promise<Result<readonly PolicyRecord[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/policies', {
      signal,
      params: {
        policy_type: params?.policyType,
        active_only: params?.activeOnly,
      },
    });
    return parseAndMapResult(
      raw,
      PolicyListWireSchema,
      (w) => w.items.map((p) => this.mapPolicyRecord(p)),
      'GET /api/v1/policies',
      this.logger,
    );
  }

  public async createPolicy(
    command: CreatePolicyCommand,
  ): Promise<Result<PolicyRecord, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/policies', {
      policy_key: command.policyKey,
      name: command.name,
      policy_type: command.policyType,
      description: command.description ?? '',
      scope_json: command.scopeJson ?? {},
      config_json: command.configJson,
      is_active: command.isActive ?? true,
      reason: command.reason,
    });
    return parseAndMapResult(
      raw,
      PolicyWireSchema,
      (w) => this.mapPolicyRecord(w),
      'POST /api/v1/policies',
      this.logger,
      201,
    );
  }

  public async updatePolicy(
    command: UpdatePolicyCommand,
  ): Promise<Result<PolicyRecord, ApiProblem>> {
    const body: Record<string, unknown> = { reason: command.reason };
    if (command.name !== undefined) body.name = command.name;
    if (command.description !== undefined) body.description = command.description;
    if (command.scopeJson !== undefined) body.scope_json = command.scopeJson;
    if (command.configJson !== undefined) body.config_json = command.configJson;
    if (command.isActive !== undefined) body.is_active = command.isActive;
    const raw = await this.http.put<unknown>(
      `/api/v1/policies/${encodeURIComponent(command.policyId)}`,
      body,
    );
    return parseAndMapResult(
      raw,
      PolicyWireSchema,
      (w) => this.mapPolicyRecord(w),
      'PUT /api/v1/policies/{id}',
      this.logger,
    );
  }

  public async deletePolicy(policyId: string, reason: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/policies/${encodeURIComponent(policyId)}`,
      { params: { reason } },
    );
    return parseAndMapResult(
      raw,
      DeletePolicyWireSchema,
      () => undefined,
      'DELETE /api/v1/policies/{id}',
      this.logger,
    );
  }

  public async listCalendarEvents(
    params?: ListCalendarEventsParams,
    signal?: AbortSignal,
  ): Promise<Result<readonly UtilityCalendarEvent[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/energy/calendar', {
      signal,
      params: {
        start_date: params?.startDate,
        end_date: params?.endDate,
        active_only: params?.activeOnly,
      },
    });
    return parseAndMapResult(
      raw,
      UtilityCalendarEventListWireSchema,
      (w) => w.items.map((ev) => this.mapCalendarEvent(ev)),
      'GET /api/v1/energy/calendar',
      this.logger,
    );
  }

  public async createCalendarEvent(
    command: CreateCalendarEventCommand,
  ): Promise<Result<UtilityCalendarEvent, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/energy/calendar', {
      event_date: command.eventDate,
      kind: command.kind,
      name: command.name,
      scope_feeder_id: command.scopeFeederId ?? null,
      is_active: command.isActive ?? true,
      reason: command.reason,
    });
    return parseAndMapResult(
      raw,
      UtilityCalendarEventWireSchema,
      (w) => this.mapCalendarEvent(w),
      'POST /api/v1/energy/calendar',
      this.logger,
      201,
    );
  }

  public async deleteCalendarEvent(
    eventId: string,
    reason: string,
  ): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/energy/calendar/${encodeURIComponent(eventId)}`,
      { params: { reason } },
    );
    return parseAndMapResult(
      raw,
      DeleteCalendarEventWireSchema,
      () => undefined,
      'DELETE /api/v1/energy/calendar/{id}',
      this.logger,
    );
  }

  public async listWebhookEndpoints(
    boundConnectionId?: string,
    signal?: AbortSignal,
  ): Promise<Result<readonly WebhookEndpoint[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/webhook-endpoints', {
      signal,
      params: {
        bound_connection_id: boundConnectionId,
      },
    });
    return parseAndMapResult(
      raw,
      WebhookEndpointListWireSchema,
      (w) => w.items.map((ep) => this.mapWebhookEndpoint(ep)),
      'GET /api/v1/webhook-endpoints',
      this.logger,
    );
  }

  public async createWebhookEndpoint(
    command: CreateWebhookEndpointCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/webhook-endpoints', {
      endpoint_slug: command.endpointSlug,
      name: command.name,
      verification_strategy: command.verificationStrategy,
      primary_secret_ref: command.primarySecretRef ?? null,
      allowed_mtls_subject: command.allowedMtlsSubject ?? null,
      description: command.description ?? '',
      bound_connection_id: command.boundConnectionId ?? null,
    });
    return parseAndMapResult(
      raw,
      WebhookEndpointWireSchema,
      (w) => this.mapWebhookEndpoint(w),
      'POST /api/v1/webhook-endpoints',
      this.logger,
      201,
    );
  }

  public async updateWebhookEndpoint(
    endpointId: string,
    command: UpdateWebhookEndpointCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const body: Record<string, unknown> = {};
    if (command.name !== undefined) body.name = command.name;
    if (command.description !== undefined) body.description = command.description;
    if (command.verificationStrategy !== undefined) {
      body.verification_strategy = command.verificationStrategy;
    }
    if (command.primarySecretRef !== undefined) {
      body.primary_secret_ref = command.primarySecretRef;
    }
    if (command.allowedMtlsSubject !== undefined) {
      body.allowed_mtls_subject = command.allowedMtlsSubject;
    }
    if (command.boundConnectionId !== undefined) {
      body.bound_connection_id = command.boundConnectionId;
    }
    if (command.isActive !== undefined) body.is_active = command.isActive;
    const raw = await this.http.put<unknown>(
      `/api/v1/webhook-endpoints/${encodeURIComponent(endpointId)}`,
      body,
    );
    return parseAndMapResult(
      raw,
      WebhookEndpointWireSchema,
      (w) => this.mapWebhookEndpoint(w),
      'PUT /api/v1/webhook-endpoints/{id}',
      this.logger,
    );
  }

  public async rotateWebhookSecret(
    endpointId: string,
    command: RotateWebhookSecretCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/webhook-endpoints/${encodeURIComponent(endpointId)}/rotate-secret`,
      {
        new_primary_secret_ref: command.newPrimarySecretRef,
        reason: command.reason,
      },
    );
    return parseAndMapResult(
      raw,
      WebhookEndpointWireSchema,
      (w) => this.mapWebhookEndpoint(w),
      'POST /api/v1/webhook-endpoints/{id}/rotate-secret',
      this.logger,
    );
  }

  public async deleteWebhookEndpoint(endpointId: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/webhook-endpoints/${encodeURIComponent(endpointId)}`,
    );
    if (!raw.ok) return raw;
    return { ok: true, value: undefined };
  }

  public async createWebhookEventRoute(
    endpointId: string,
    command: CreateWebhookEventRouteCommand,
  ): Promise<Result<WebhookEventRoute, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/webhook-endpoints/${encodeURIComponent(endpointId)}/routes`,
      {
        event_pattern: command.eventPattern,
        payload_semantic: command.payloadSemantic,
        dispatch_mode: command.dispatchMode,
        target_ref: command.targetRef,
        correlation_key_path: command.correlationKeyPath ?? null,
        priority: command.priority ?? 100,
        is_active: command.isActive ?? true,
      },
    );
    return parseAndMapResult(
      raw,
      WebhookEventRouteWireSchema,
      (w) => this.mapWebhookRoute(w),
      'POST /api/v1/webhook-endpoints/{id}/routes',
      this.logger,
      201,
    );
  }

  public async deleteWebhookEventRoute(
    endpointId: string,
    routeId: string,
  ): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/webhook-endpoints/${encodeURIComponent(endpointId)}/routes/${encodeURIComponent(routeId)}`,
    );
    if (!raw.ok) return raw;
    return { ok: true, value: undefined };
  }
}
