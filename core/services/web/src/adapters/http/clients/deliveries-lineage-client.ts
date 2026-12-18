import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  AuditLogItem,
  DeliveryLedgerDetail,
  DeliveryLedgerItem,
  DeliveryReplayResult,
  LineageSearchResult,
  OpsPage,
  ReplayExecuteCommand,
  ReplayExecuteResult,
  ReplayPreviewRequest,
  ReplayPreviewResult,
} from '../../../domain';
import type { ListAuditLogParams, ListDeliveriesParams } from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import {
  AuditLogListWireSchema,
  DeliveriesListWireSchema,
  DeliveryDetailWireSchema,
  DeliveryReplayWireSchema,
  LineageSearchWireSchema,
  ReplayExecuteWireSchema,
  ReplayPreviewWireSchema,
} from '../schemas';
import { mapLineageBatch, mapLineageTrace } from './mappers';

export class DeliveriesLineageHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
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
      { reason, idempotency_key: cleanKey },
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
        batches: w.batches.map((b) => mapLineageBatch(b)),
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
        traces: w.traces.map((t) => mapLineageTrace(t)),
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
}
