import { FetchHttpClientAdapter } from '@integrena/ui/network';
import { RecordingLoggerFake } from '@integrena/ui/testing';
import { describe, expect, it } from 'vitest';
import { HttpOpsCockpitRepository } from '../adapters/http';
import { ReplayStage, ReplayStatus, ReplayTargetType } from '../domain';

function buildJsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

describe('HttpOpsCockpitRepository', () => {
  it('injects X-Org-Unit-Id header and maps snake_case health overview DTO', async () => {
    const captured: { url: string; headers: Headers | null } = { url: '', headers: null };
    const fetchMock: typeof fetch = async (input, init) => {
      captured.url = String(input);
      captured.headers = new Headers(init?.headers);
      return buildJsonResponse({
        utility_id: 'acme-grid',
        env: 'prod',
        interval_completeness_pct: 99.85,
        raw_rows_24h: 1000,
        valid_rows_24h: 998,
        quarantined_rows_24h: 2,
        duplicate_rows_24h: 0,
        active_extraction_jobs: 1,
        open_meter_events: 0,
        escalated_meter_events: 0,
        failed_deliveries_24h: 0,
        computed_at_utc: '2026-12-08T12:00:00Z',
      });
    };

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      getToken: () => 'jwt-token-123',
      getOrgUnitId: () => 'div_north',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const result = await repo.getHealthOverview();
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.value.utilityId).toBe('acme-grid');
      expect(result.value.intervalCompletenessPct).toBe(99.85);
      expect(result.value.rawRows24h).toBe(1000);
    }
    expect(captured.url).toBe('https://api.integrena.local/api/v1/health/overview');
    expect(captured.headers?.get('Authorization')).toBe('Bearer jwt-token-123');
    expect(captured.headers?.get('X-Org-Unit-Id')).toBe('div_north');
  });

  it('returns SCHEMA_DRIFT ApiProblem when backend payload violates Zod wire contract', async () => {
    const fetchMock: typeof fetch = async () =>
      buildJsonResponse({
        utility_id: 'acme-grid',
        // missing required fields intentionally
      });

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const result = await repo.getHealthOverview();
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe('SCHEMA_DRIFT');
    }
  });

  it('preserves FastAPI structured detail code, message, and remediation_hint on error', async () => {
    const fetchMock: typeof fetch = async () =>
      buildJsonResponse(
        {
          detail: {
            code: 'AUTHZ_UNAVAILABLE',
            message: 'Local PDP authorization runtime is unreachable.',
            remediation_hint: 'Check PostgreSQL PDP connectivity before retrying.',
          },
        },
        503,
      );

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const result = await repo.listPipelines();
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.status).toBe(503);
      expect(result.error.serverCode).toBe('AUTHZ_UNAVAILABLE');
      expect(result.error.message).toContain('Local PDP');
      expect(result.error.remediationHint).toContain('PostgreSQL PDP');
    }
  });

  it('forwards Idempotency-Key header when executing surgical replay', async () => {
    const captured: { headers: Headers | null } = { headers: null };
    const fetchMock: typeof fetch = async (_input, init) => {
      captured.headers = new Headers(init?.headers);
      return buildJsonResponse({
        replay_id: 'ig_rpl_1',
        trace_id: 'ig_trc_1',
        target_stage: ReplayStage.STAGE_3_SILVER_EGRESS,
        target_type: ReplayTargetType.RECORD,
        target_id: 'ig_dlv_1',
        status: ReplayStatus.INITIATED,
        initiated_at_utc: '2026-12-08T12:00:00Z',
        audit_log_id: 'ig_aud_1',
        was_idempotency_hit: false,
      });
    };

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const res = await repo.executeReplay({
      targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
      targetType: ReplayTargetType.RECORD,
      targetId: 'ig_dlv_1',
      reason: 'INC-101: MDM recovered',
      idempotencyKey: 'idem-inc-101',
    });

    expect(res.ok).toBe(true);
    expect(captured.headers?.get('Idempotency-Key')).toBe('idem-inc-101');
  });

  it('encodes slash-delimited workflow IDs per path segment without emitting %2F', async () => {
    const capturedUrls: string[] = [];
    const fetchMock: typeof fetch = async (input) => {
      capturedUrls.push(String(input));
      return buildJsonResponse({
        summary: {
          workflow_id: 'sync/sap/meter:001',
          run_id: 'run-1',
          workflow_type: 'energy.ConnectionEntitySyncWorkflow',
          status: 'COMPLETED',
          task_queue: 'default',
          start_time_utc: '2026-12-11T10:00:00Z',
          close_time_utc: '2026-12-11T10:00:05Z',
          execution_duration_ms: 5000,
          history_length: 12,
        },
        steps: [],
        history_truncated: false,
        total_history_length: 12,
      });
    };

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const res = await repo.getWorkflowDetail('sync/sap/meter:001');
    expect(res.ok).toBe(true);
    expect(capturedUrls[0]).toBe(
      'https://api.integrena.local/api/v1/workflows/sync/sap/meter%3A001',
    );
  });

  it('parses HTTP 202 schedule trigger response', async () => {
    const captured: { url: string; method: string } = { url: '', method: '' };
    const fetchMock: typeof fetch = async (input, init) => {
      captured.url = String(input);
      captured.method = init?.method ?? 'GET';
      return buildJsonResponse(
        {
          status: 'TRIGGERED',
          resource_id: 'sched/meters/15m',
          audit_log_id: 'ig_aud_sched_1',
        },
        202,
      );
    };

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const res = await repo.triggerSchedule('sched/meters/15m');
    expect(res.ok).toBe(true);
    expect(captured.method).toBe('POST');
    expect(captured.url).toBe(
      'https://api.integrena.local/api/v1/workflows/schedules/sched/meters/15m/trigger',
    );
  });

  it('maps notification inbox wire payload with typed AlertCategory', async () => {
    const fetchMock: typeof fetch = async () =>
      buildJsonResponse({
        items: [
          {
            id: 'ntf_1',
            event_type: 'energy.outage.escalated',
            category: 'OUTAGE',
            severity: 'CRITICAL',
            title: 'Outage alert',
            body: 'Feeder offline',
            dedup_key: 'outage:1',
            source_service: 'energy.outage_escalation',
            correlation_id: 'wf-1',
            deep_link_path: '/explorer?entityKey=meter_events&q=FDR-1',
            suppressed_count: 3,
            created_at: '2026-12-11T10:00:00Z',
            is_read: false,
            read_at: null,
            acknowledged_at: null,
          },
        ],
        total: 1,
        unread_count: 1,
      });

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const res = await repo.listNotificationInbox();
    expect(res.ok).toBe(true);
    if (res.ok) {
      expect(res.value.items[0]?.category).toBe('OUTAGE');
      expect(res.value.unreadCount).toBe(1);
    }
  });

  it('parses /api/v1/data entities catalog, schema-driven records, and orphan quality report', async () => {
    const fetchMock: typeof fetch = async (input) => {
      const url = String(input);
      if (url.endsWith('/api/v1/data/entities')) {
        return buildJsonResponse({
          entities: [
            {
              entity_key: 'consumers',
              label: 'Consumers',
              canonical_entity_type: 'CONSUMER',
              primary_key: 'account_number',
              storage_tier: 'POSTGRES',
              pii_protected: true,
              total_count: 1,
              columns: [
                { key: 'account_number', label: 'Account Number', data_type: 'string', primary: true, pii: false, filterable: true, sortable: true, hidden_by_default: false },
                { key: 'full_name', label: 'Customer Name', data_type: 'string', pii: true, primary: false, filterable: true, sortable: true, hidden_by_default: false },
              ],
            },
          ],
        });
      }
      if (url.includes('/api/v1/data/entities/consumers/records')) {
        return buildJsonResponse({
          entity_key: 'consumers',
          label: 'Consumers',
          total_count: 1,
          limit: 50,
          offset: 0,
          pii_masked: true,
          columns: [
            { key: 'account_number', label: 'Account Number', data_type: 'string', primary: true, pii: false, filterable: true, sortable: true, hidden_by_default: false },
            { key: 'full_name', label: 'Customer Name', data_type: 'string', pii: true, primary: false, filterable: true, sortable: true, hidden_by_default: false },
          ],
          rows: [{ id: 'ig_cns_1', account_number: 'ACC-1', full_name: 'A*** S***' }],
        });
      }
      return buildJsonResponse({
        total_orphan_count: 1,
        checks: [
          {
            check_key: 'meter_assets_missing_hes_binding',
            label: 'Active Meter Assets without a Head-End System routing binding',
            source_entity_key: 'meter_assets',
            target_entity_key: 'meter_hes_bindings',
            orphan_count: 1,
            sample_keys: ['M-999'],
          },
        ],
      });
    };

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const catRes = await repo.listDataEntities();
    expect(catRes.ok).toBe(true);
    if (catRes.ok) {
      expect(catRes.value[0]?.entityKey).toBe('consumers');
      expect(catRes.value[0]?.piiProtected).toBe(true);
    }

    const recRes = await repo.listDataEntityRecords({ entityKey: 'consumers' });
    expect(recRes.ok).toBe(true);
    if (recRes.ok) {
      expect(recRes.value.piiMasked).toBe(true);
      expect(recRes.value.rows[0]?.['full_name']).toBe('A*** S***');
    }

    const orphanRes = await repo.getOrphanQualityReport();
    expect(orphanRes.ok).toBe(true);
    if (orphanRes.ok) {
      expect(orphanRes.value.totalOrphanCount).toBe(1);
    }
  });

  it('parses /api/v1/data entity record detail with CIM lineage, raw_event, batches, and deliveries', async () => {
    const fetchMock: typeof fetch = async () =>
      buildJsonResponse({
        entity_key: 'meter_assets',
        record_id: 'ig_mtr_01',
        pii_masked: false,
        columns: [
          { key: 'meter_serial', label: 'Meter Serial', data_type: 'string', primary: true, pii: false, filterable: true, sortable: true, hidden_by_default: false },
        ],
        data: { id: 'ig_mtr_01', meter_serial: 'M-100' },
        lineage: {
          service_point_code: 'SP-100',
          account_number: 'ACC-1001',
          premise_code: 'PRM-100',
          hes_vendor: 'landis_gyr',
          hes_endpoint_key: 'lg-west-01',
          hes_device_id: 'DEV-LG-100',
          substation_id: 'SUB-01',
          feeder_id: 'FDR-7',
          transformer_id: 'TX-42',
          raw_event: {
            id: 'ig_raw_1',
            source_system: 'sap_isu',
            event_type: 'sync.meter_assets',
            status: 'NORMALIZED',
            payload_sha256: 'a'.repeat(64),
            payload_bytes: 512,
            bronze_uri: null,
            received_at_utc: '2026-12-10T10:00:00Z',
          },
          batches: [
            {
              id: 'ig_bat_1',
              hes_vendor: 'landis_gyr',
              bronze_uri: 'bronze/b1.xml',
              bronze_sha256: 'b'.repeat(64),
              silver_uri: 'silver/b1.parquet',
              status: 'NORMALIZED',
              raw_row_count: 10,
              valid_row_count: 10,
              quarantined_row_count: 0,
            },
          ],
          deliveries: [
            {
              id: 'ig_dlv_1',
              target_system: 'oracle_mdm',
              transport: 'REST',
              status: 'FAILED',
              external_ack_id: null,
              http_status_code: 503,
              error_code: 'HTTP_503',
            },
          ],
          gem_entries: [
            {
              external_system: 'SAP_ISU',
              external_id: 'EQ-100',
              entity_type: 'METER_ASSET',
            },
          ],
          traces: [
            {
              trace_id: 'trc_1',
              parent_trace_id: null,
              original_trace_id: null,
              correlation_id: 'corr_1',
              status: 'COMPLETED',
              primary_layer: 'SILVER',
              replay_count: 0,
              created_at: '2026-12-10T10:00:00Z',
            },
          ],
        },
      });

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const res = await repo.getDataEntityRecordDetail('meter_assets', 'M-100');
    expect(res.ok).toBe(true);
    if (res.ok) {
      expect(res.value.recordId).toBe('ig_mtr_01');
      expect(res.value.lineage.hesVendor).toBe('landis_gyr');
      expect(res.value.lineage.feederId).toBe('FDR-7');
      expect(res.value.lineage.rawEvent?.id).toBe('ig_raw_1');
      expect(res.value.lineage.gemEntries[0]?.externalId).toBe('EQ-100');
      expect(res.value.lineage.batches[0]?.id).toBe('ig_bat_1');
      expect(res.value.lineage.deliveries[0]?.status).toBe('FAILED');
      expect(res.value.lineage.traces[0]?.traceId).toBe('trc_1');
    }
  });

  it('calls connection-scoped entity records and record detail endpoints', async () => {
    const requestedUrls: string[] = [];
    const fetchMock: typeof fetch = async (input) => {
      const url = typeof input === 'string' ? input : input.toString();
      requestedUrls.push(url);
      if (url.endsWith('/records/ig_mtr_01')) {
        return buildJsonResponse({
          entity_key: 'meter_assets',
          record_id: 'ig_mtr_01',
          pii_masked: false,
          columns: [
            { key: 'meter_serial', label: 'Meter Serial', data_type: 'string', primary: true, pii: false, filterable: true, sortable: true, hidden_by_default: false },
          ],
          data: { id: 'ig_mtr_01', meter_serial: 'M-100' },
          lineage: {
            service_point_code: 'SP-100',
            account_number: null,
            premise_code: null,
            hes_vendor: null,
            hes_endpoint_key: null,
            hes_device_id: null,
            substation_id: null,
            feeder_id: null,
            transformer_id: null,
            raw_event: null,
            batches: [],
            deliveries: [],
            gem_entries: [],
            traces: [],
          },
        });
      }
      return buildJsonResponse({
        entity_key: 'meter_assets',
        label: 'Meter Assets',
        total_count: 1,
        limit: 50,
        offset: 0,
        pii_masked: false,
        columns: [
          { key: 'meter_serial', label: 'Meter Serial', data_type: 'string', primary: true, pii: false, filterable: true, sortable: true, hidden_by_default: false },
        ],
        rows: [{ id: 'ig_mtr_01', meter_serial: 'M-100' }],
      });
    };

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const listRes = await repo.listConnectionEntityRecords({
      connectionId: 'ig_con_1',
      entityId: 'ig_ent_1',
      query: 'M-100',
    });
    expect(listRes.ok).toBe(true);
    expect(requestedUrls[0]).toContain(
      '/api/v1/connections/ig_con_1/entities/ig_ent_1/records?q=M-100',
    );

    const detailRes = await repo.getConnectionEntityRecordDetail(
      'ig_con_1',
      'ig_ent_1',
      'ig_mtr_01',
    );
    expect(detailRes.ok).toBe(true);
    expect(requestedUrls[1]).toBe(
      'https://api.integrena.local/api/v1/connections/ig_con_1/entities/ig_ent_1/records/ig_mtr_01',
    );
  });

  it('maps getDeliveryDetail (with updatedAtUtc), listWorkflowCatalog, getWorkflowDetail, and stopEntitySync', async () => {
    const requests: string[] = [];
    const fetchMock: typeof fetch = async (input, init) => {
      const url = String(input);
      requests.push(`${init?.method ?? 'GET'} ${url}`);
      if (url.includes('/api/v1/deliveries/ig_dlv_9')) {
        return buildJsonResponse({
          id: 'ig_dlv_9',
          idempotency_key: 'oms:k1',
          target_system: 'oms',
          transport: 'REST',
          source_ref_type: 'METER_EVENT',
          source_ref_id: 'ig_mev_9',
          correlation_id: 'batch-9',
          status: 'DELIVERED',
          attempt_count: 1,
          http_status_code: 202,
          external_ack_id: 'oms-ack-9',
          payload_sha256: 'a'.repeat(64),
          outbound_payload_uri: null,
          error_code: null,
          error_detail: null,
          record_count: 1,
          created_at_utc: '2026-12-15T10:00:00Z',
          updated_at_utc: '2026-12-15T10:00:02Z',
          delivered_at_utc: '2026-12-15T10:00:02Z',
          request_payload_json: { count: 1 },
          response_payload_json: { ackId: 'oms-ack-9' },
          workflow_id: 'stream-outage_telemetry-batch-9',
        });
      }
      if (url.endsWith('/api/v1/workflows/catalog')) {
        return buildJsonResponse({
          items: [
            {
              workflow_type: 'energy.OutageBatchWorkflow',
              display_name: 'Real-Time Outage Detection & OMS Delivery',
              category: 'BUSINESS',
              trigger_kind: 'STREAM',
              task_queue: 'critical',
              description: 'Processes Last-Gasp outages.',
            },
          ],
        });
      }
      if (url.includes('/api/v1/workflows/stream-outage_telemetry-batch-9')) {
        return buildJsonResponse({
          summary: {
            workflow_id: 'stream-outage_telemetry-batch-9',
            run_id: 'run-9',
            workflow_type: 'energy.OutageBatchWorkflow',
            display_name: 'Real-Time Outage Detection & OMS Delivery',
            status: 'COMPLETED',
            task_queue: 'critical',
            start_time_utc: '2026-12-15T10:00:00Z',
            close_time_utc: '2026-12-15T10:00:02Z',
            execution_duration_ms: 2000,
            history_length: 8,
          },
          steps: [],
          history_truncated: false,
          total_history_length: 8,
          correlation_id: 'batch-9',
          raw_event: null,
          deliveries: [],
          batch_records: [],
        });
      }
      return buildJsonResponse({
        entity: {
          id: 'ig_ent_1',
          connection_id: 'ig_con_1',
          source_entity_name: 'MeterAssets',
          canonical_entity_type: 'METER_ASSET',
          is_enabled: true,
          sync_mode: 'MANUAL',
          sync_strategy: 'INCREMENTAL',
          sync_from: 'ALL',
          sync_from_at_utc: null,
          schedule_interval: null,
          temporal_schedule_id: null,
          checkpoint_cursor: null,
          last_synced_at_utc: null,
          last_sync_status: null,
          total_records_synced: 0,
          entity_schema: {},
          created_at_utc: '2026-12-15T09:00:00Z',
          updated_at_utc: '2026-12-15T10:00:00Z',
        },
        canceled_run_ids: ['ig_run_1'],
        schedule_cleared: true,
      });
    };

    const logger = new RecordingLoggerFake();
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      fetchImpl: fetchMock,
      logger,
    });
    const repo = new HttpOpsCockpitRepository(client, logger);

    const dlvRes = await repo.getDeliveryDetail('ig_dlv_9');
    expect(dlvRes.ok).toBe(true);
    if (dlvRes.ok) {
      expect(dlvRes.value.updatedAtUtc).toBe('2026-12-15T10:00:02Z');
      expect(dlvRes.value.workflowId).toBe('stream-outage_telemetry-batch-9');
    }

    const catRes = await repo.listWorkflowCatalog();
    expect(catRes.ok).toBe(true);
    if (catRes.ok) {
      expect(catRes.value[0]?.displayName).toBe('Real-Time Outage Detection & OMS Delivery');
    }

    const wfRes = await repo.getWorkflowDetail('stream-outage_telemetry-batch-9');
    expect(wfRes.ok).toBe(true);
    if (wfRes.ok) {
      expect(wfRes.value.summary.displayName).toBe('Real-Time Outage Detection & OMS Delivery');
    }

    const stopRes = await repo.stopEntitySync('ig_con_1', 'ig_ent_1', true);
    expect(stopRes.ok).toBe(true);
    if (stopRes.ok) {
      expect(stopRes.value.canceledRunIds).toEqual(['ig_run_1']);
      expect(stopRes.value.scheduleCleared).toBe(true);
    }
    expect(requests.length).toBe(4);
  });
});
