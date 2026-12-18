import { FetchHttpClientAdapter } from '@integrena/ui/network';
import { RecordingLoggerFake } from '@integrena/ui/testing';
import { describe, expect, it } from 'vitest';
import { HttpOpsCockpitRepository } from '../adapters/http';

function buildJsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function makeRepo(fetchImpl: typeof fetch): HttpOpsCockpitRepository {
  const logger = new RecordingLoggerFake();
  const client = new FetchHttpClientAdapter({
    baseUrl: 'https://api.integrena.local',
    fetchImpl,
    logger,
  });
  return new HttpOpsCockpitRepository(client, logger);
}

describe('HttpOpsCockpitRepository Workflows & Schedules', () => {
  it('encodes slash-delimited workflow IDs per path segment without emitting %2F', async () => {
    const capturedUrls: string[] = [];
    const repo = makeRepo(async (input) => {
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
    });

    const res = await repo.getWorkflowDetail('sync/sap/meter:001');
    expect(res.ok).toBe(true);
    expect(capturedUrls[0]).toBe(
      'https://api.integrena.local/api/v1/workflows/sync/sap/meter%3A001',
    );
  });

  it('parses HTTP 202 schedule trigger response', async () => {
    const captured: { url: string; method: string } = { url: '', method: '' };
    const repo = makeRepo(async (input, init) => {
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
    });

    const res = await repo.triggerSchedule('sched/meters/15m');
    expect(res.ok).toBe(true);
    expect(captured.method).toBe('POST');
    expect(captured.url).toBe(
      'https://api.integrena.local/api/v1/workflows/schedules/sched/meters/15m/trigger',
    );
  });

  it('maps listWorkflowCatalog and getWorkflowDetail displayName fields', async () => {
    const requestedUrls: string[] = [];
    const repo = makeRepo(async (input) => {
      const url = String(input);
      requestedUrls.push(url);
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
    });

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
    expect(requestedUrls).toEqual([
      'https://api.integrena.local/api/v1/workflows/catalog',
      'https://api.integrena.local/api/v1/workflows/stream-outage_telemetry-batch-9',
    ]);
  });
});
