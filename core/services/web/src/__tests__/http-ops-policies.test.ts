import { FetchHttpClientAdapter } from '@integrena/ui/network';
import { RecordingLoggerFake } from '@integrena/ui/testing';
import { describe, expect, it } from 'vitest';
import { HttpOpsCockpitRepository } from '../adapters/http';
import { CalendarEventKind } from '../domain';

function buildJsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function makeRepo(fetchMock: typeof fetch): HttpOpsCockpitRepository {
  const logger = new RecordingLoggerFake();
  const client = new FetchHttpClientAdapter({
    baseUrl: 'https://api.integrena.local',
    fetchImpl: fetchMock,
    logger,
  });
  return new HttpOpsCockpitRepository(client, logger);
}

const SAMPLE_POLICY_WIRE = {
  id: 'ig_pol_01',
  policy_key: 'credit_disconnect_default',
  name: 'Residential Credit Disconnect',
  policy_type: 'energy.remote_disconnect',
  description: 'Default residential rules',
  scope_json: { tariff_class: 'RESIDENTIAL' },
  config_json: { iana_timezone: 'Asia/Kolkata' },
  version: 2,
  is_active: true,
  updated_by: 'usr_operator',
  created_at_utc: '2026-12-01T00:00:00Z',
  updated_at_utc: '2026-12-02T00:00:00Z',
};

describe('HttpOpsCockpitRepository Policies & Calendar Wire Contracts', () => {
  it('maps policy type descriptors from GET /api/v1/policies/types', async () => {
    const repo = makeRepo(async () =>
      buildJsonResponse({
        items: [
          {
            policy_type: 'energy.remote_disconnect',
            display_name: 'Remote Meter Disconnection',
            description: 'Regulatory disconnect windows',
            category: 'ENERGY',
            default_config: { iana_timezone: 'Asia/Kolkata' },
            fields: [
              {
                key: 'iana_timezone',
                label: 'Utility Timezone',
                field_type: 'STRING',
                section: 'Window',
                description: 'IANA zone',
                required: true,
                default_value: 'Asia/Kolkata',
                placeholder: 'Asia/Kolkata',
                min_value: null,
                max_value: null,
                options: [],
              },
            ],
          },
        ],
      }),
    );

    const res = await repo.listPolicyTypes();
    expect(res.ok).toBe(true);
    if (res.ok) {
      expect(res.value[0]?.policyType).toBe('energy.remote_disconnect');
      expect(res.value[0]?.fields[0]?.key).toBe('iana_timezone');
    }
  });

  it('lists generic policies with query filters', async () => {
    let seenUrl = '';
    const repo = makeRepo(async (input) => {
      seenUrl = String(input);
      return buildJsonResponse({ items: [SAMPLE_POLICY_WIRE] });
    });

    const listed = await repo.listPolicies({
      policyType: 'energy.remote_disconnect',
      activeOnly: true,
    });
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.value[0]?.id).toBe('ig_pol_01');
      expect(listed.value[0]?.version).toBe(2);
    }
    expect(seenUrl).toBe(
      'https://api.integrena.local/api/v1/policies?policy_type=energy.remote_disconnect&active_only=true',
    );
  });

  it('creates a policy with HTTP 201 wire schema validation', async () => {
    let capturedBody = '';
    const repo = makeRepo(async (_input, init) => {
      capturedBody = String(init?.body ?? '');
      return buildJsonResponse(SAMPLE_POLICY_WIRE, 201);
    });

    const created = await repo.createPolicy({
      policyKey: 'credit_disconnect_default',
      name: 'Residential Credit Disconnect',
      policyType: 'energy.remote_disconnect',
      configJson: { iana_timezone: 'Asia/Kolkata' },
      reason: 'CHG-100: Initial policy',
    });
    expect(created.ok).toBe(true);
    expect(JSON.parse(capturedBody)).toMatchObject({
      policy_key: 'credit_disconnect_default',
      reason: 'CHG-100: Initial policy',
    });
  });

  it('updates a policy using an explicit sparse request body', async () => {
    let capturedBody = '';
    const repo = makeRepo(async (_input, init) => {
      capturedBody = String(init?.body ?? '');
      return buildJsonResponse({ ...SAMPLE_POLICY_WIRE, name: 'Updated Name', version: 3 });
    });

    const updated = await repo.updatePolicy({
      policyId: 'ig_pol_01',
      name: 'Updated Name',
      reason: 'CHG-101: Renamed policy',
    });
    expect(updated.ok).toBe(true);
    expect(JSON.parse(capturedBody)).toEqual({
      name: 'Updated Name',
      reason: 'CHG-101: Renamed policy',
    });
  });

  it('validates HTTP 200 JSON response when deleting a policy', async () => {
    let seenUrl = '';
    const repo = makeRepo(async (input) => {
      seenUrl = String(input);
      return buildJsonResponse({ deleted: true, policy_id: 'ig_pol_01' }, 200);
    });

    const deleted = await repo.deletePolicy('ig_pol_01', 'CHG-901: Retired seasonal rule');
    expect(deleted.ok).toBe(true);
    expect(seenUrl).toBe(
      'https://api.integrena.local/api/v1/policies/ig_pol_01?reason=CHG-901%3A+Retired+seasonal+rule',
    );
  });

  it('rejects malformed policy delete payload via schema validation', async () => {
    const repo = makeRepo(async () => buildJsonResponse({ unexpected: true }, 200));
    const deleted = await repo.deletePolicy('ig_pol_01', 'CHG-902: Bad payload check');
    expect(deleted.ok).toBe(false);
  });

  it('creates a utility calendar event via POST /api/v1/energy/calendar', async () => {
    const repo = makeRepo(async () =>
      buildJsonResponse(
        {
          id: 'ig_cal_01',
          event_date: '2026-07-04',
          kind: 'WEATHER_MORATORIUM',
          name: 'Heatwave',
          scope_feeder_id: 'FDR-01',
          is_active: true,
          created_at_utc: '2026-07-01T00:00:00Z',
        },
        201,
      ),
    );

    const created = await repo.createCalendarEvent({
      eventDate: '2026-07-04',
      kind: CalendarEventKind.WEATHER_MORATORIUM,
      name: 'Heatwave',
      scopeFeederId: 'FDR-01',
      reason: 'NWS heat advisory',
    });
    expect(created.ok).toBe(true);
    if (created.ok) {
      expect(created.value.scopeFeederId).toBe('FDR-01');
    }
  });

  it('validates HTTP 200 JSON response when deleting a calendar event', async () => {
    let seenUrl = '';
    const repo = makeRepo(async (input) => {
      seenUrl = String(input);
      return buildJsonResponse({ deleted: true, event_id: 'ig_cal_01' }, 200);
    });

    const deleted = await repo.deleteCalendarEvent('ig_cal_01', 'Heat advisory lifted');
    expect(deleted.ok).toBe(true);
    expect(seenUrl).toBe(
      'https://api.integrena.local/api/v1/energy/calendar/ig_cal_01?reason=Heat+advisory+lifted',
    );
  });
});
