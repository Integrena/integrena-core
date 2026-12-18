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

describe('HttpOpsCockpitRepository Notifications', () => {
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
});
