import type { ApiProblem, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  DataEntityColumn,
  DataEntityRecordDetail,
  DataEntityRecordsPage,
  DataRecordRawEventLineage,
  LineageBatchSummary,
  LineageDeliverySummary,
  LineageTraceItem,
} from '../../../domain';
import { parseAndMapResult } from '../parse-wire';
import {
  DataEntityRecordDetailWireSchema,
  DataEntityRecordsWireSchema,
  type LineageBatchSummaryWireSchema,
  type LineageTraceItemWireSchema,
} from '../schemas';

export function mapVoidResult(raw: Result<unknown, ApiProblem>): Result<void, ApiProblem> {
  if (!raw.ok) {
    return raw;
  }
  return { ok: true, value: undefined };
}

export function encodePathSegments(raw: string): string {
  return raw
    .split('/')
    .map((segment) => {
      if (segment === '.') return '%2E';
      if (segment === '..') return '%2E%2E';
      return encodeURIComponent(segment);
    })
    .join('/');
}

export function mapColumnSchema(c: {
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

export function mapRawEventLineage(r: {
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
}): DataRecordRawEventLineage {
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

export function mapLineageDelivery(d: {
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
}): LineageDeliverySummary {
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

export function mapLineageBatch(
  b: ReturnType<typeof LineageBatchSummaryWireSchema.parse>,
): LineageBatchSummary {
  return {
    id: b.id,
    hesVendor: b.hes_vendor,
    bronzeUri: b.bronze_uri,
    bronzeSha256: b.bronze_sha256,
    silverUri: b.silver_uri,
    status: b.status,
    rawRowCount: b.raw_row_count,
    validRowCount: b.valid_row_count,
    quarantinedRowCount: b.quarantined_row_count,
  };
}

export function mapLineageTrace(
  t: ReturnType<typeof LineageTraceItemWireSchema.parse>,
): LineageTraceItem {
  return {
    traceId: t.trace_id,
    parentTraceId: t.parent_trace_id,
    originalTraceId: t.original_trace_id,
    correlationId: t.correlation_id,
    status: t.status,
    primaryLayer: t.primary_layer,
    replayCount: t.replay_count,
    createdAt: t.created_at,
  };
}

export function parseEntityRecordsResponse(
  raw: Result<unknown, ApiProblem>,
  endpoint: string,
  logger?: FrontendLoggerPort,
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
      columns: w.columns.map((c) => mapColumnSchema(c)),
      rows: w.rows,
    }),
    endpoint,
    logger,
  );
}

export function parseEntityRecordDetailResponse(
  raw: Result<unknown, ApiProblem>,
  endpoint: string,
  logger?: FrontendLoggerPort,
): Result<DataEntityRecordDetail, ApiProblem> {
  return parseAndMapResult(
    raw,
    DataEntityRecordDetailWireSchema,
    (w) => ({
      entityKey: w.entity_key,
      recordId: w.record_id,
      piiMasked: w.pii_masked,
      columns: w.columns.map((c) => mapColumnSchema(c)),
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
        rawEvent: w.lineage.raw_event ? mapRawEventLineage(w.lineage.raw_event) : null,
        batches: w.lineage.batches.map((b) => mapLineageBatch(b)),
        deliveries: w.lineage.deliveries.map((d) => mapLineageDelivery(d)),
        gemEntries: w.lineage.gem_entries.map((g) => ({
          externalSystem: g.external_system,
          externalId: g.external_id,
          entityType: g.entity_type,
        })),
        traces: w.lineage.traces.map((t) => mapLineageTrace(t)),
        workflowId: w.lineage.workflow_id ?? null,
      },
    }),
    endpoint,
    logger,
  );
}
