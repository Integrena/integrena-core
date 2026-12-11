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
        open_outages: 0,
        escalated_outages: 0,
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
            source_service: 'energy.storm_escalation',
            correlation_id: 'wf-1',
            deep_link_path: '/outages?feederId=FDR-1',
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
});
