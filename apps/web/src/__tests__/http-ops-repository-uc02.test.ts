import { FetchHttpClientAdapter } from '@integrena/ui/network';
import { RecordingLoggerFake } from '@integrena/ui/testing';
import { describe, expect, it } from 'vitest';
import { HttpOpsCockpitRepository } from '../adapters/http';
import {
  CalendarEventKind,
  WebhookDispatchMode,
  WebhookPayloadSemantic,
  WebhookVerificationStrategy,
} from '../domain';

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

const SAMPLE_ENDPOINT_WIRE = {
  id: 'ig_wh_01',
  endpoint_slug: 'oracle-mdm',
  ingress_path: '/api/v1/ingress/oracle-mdm',
  name: 'Oracle MDM',
  description: 'MDM ingress',
  verification_strategy: 'MUTUAL_TLS',
  primary_secret_ref: null,
  secondary_secret_ref: null,
  allowed_mtls_subject: 'CN=mdm.utility.internal',
  secret_rotated_at_utc: null,
  bound_connection_id: 'ig_con_mdm',
  is_active: true,
  event_routes: [
    {
      id: 'ig_wrt_01',
      endpoint_id: 'ig_wh_01',
      event_pattern: 'mdm.remote_disconnect.requested',
      payload_semantic: 'COMMAND',
      dispatch_mode: 'START_WORKFLOW',
      target_ref: 'energy.RemoteDisconnectBatchWorkflow',
      correlation_key_path: 'batch_id',
      priority: 10,
      is_active: true,
      created_at_utc: '2026-12-01T00:00:00Z',
    },
    {
      id: 'ig_wrt_02',
      endpoint_id: 'ig_wh_01',
      event_pattern: 'mdm.service_orders.updated',
      payload_semantic: 'DATA',
      dispatch_mode: 'SYNC_ENTITY',
      target_ref: 'ig_ent_svc',
      correlation_key_path: null,
      priority: 100,
      is_active: true,
      created_at_utc: '2026-12-01T00:00:00Z',
    },
  ],
  created_at_utc: '2026-12-01T00:00:00Z',
  updated_at_utc: '2026-12-01T00:00:00Z',
};

describe('HttpOpsCockpitRepository UC-02 Wire Contracts', () => {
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

  it('lists webhook endpoints with aligned verification strategies', async () => {
    const repo = makeRepo(async () => buildJsonResponse({ items: [SAMPLE_ENDPOINT_WIRE] }));
    const listed = await repo.listWebhookEndpoints('ig_con_mdm');
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      const ep = listed.value[0];
      expect(ep?.verificationStrategy).toBe(WebhookVerificationStrategy.MUTUAL_TLS);
      expect(ep?.eventRoutes[0]?.dispatchMode).toBe(WebhookDispatchMode.START_WORKFLOW);
      expect(ep?.eventRoutes[1]?.dispatchMode).toBe(WebhookDispatchMode.SYNC_ENTITY);
      expect(ep?.eventRoutes[1]?.payloadSemantic).toBe(WebhookPayloadSemantic.DATA);
    }
  });

  it('creates an mTLS webhook endpoint via POST /api/v1/webhook-endpoints', async () => {
    let capturedBody = '';
    const repo = makeRepo(async (_input, init) => {
      capturedBody = String(init?.body ?? '');
      return buildJsonResponse(SAMPLE_ENDPOINT_WIRE, 201);
    });

    const created = await repo.createWebhookEndpoint({
      endpointSlug: 'oracle-mdm',
      name: 'Oracle MDM',
      verificationStrategy: WebhookVerificationStrategy.MUTUAL_TLS,
      primarySecretRef: null,
      allowedMtlsSubject: 'CN=mdm.utility.internal',
      boundConnectionId: 'ig_con_mdm',
    });
    expect(created.ok).toBe(true);
    expect(JSON.parse(capturedBody)).toMatchObject({
      verification_strategy: 'MUTUAL_TLS',
      allowed_mtls_subject: 'CN=mdm.utility.internal',
      primary_secret_ref: null,
    });
  });

  it('updates webhook endpoint active status using sparse PUT body', async () => {
    let capturedMethod = '';
    let capturedBody = '';
    const repo = makeRepo(async (_input, init) => {
      capturedMethod = init?.method ?? 'GET';
      capturedBody = String(init?.body ?? '');
      return buildJsonResponse({ ...SAMPLE_ENDPOINT_WIRE, is_active: false });
    });

    const updated = await repo.updateWebhookEndpoint('ig_wh_01', { isActive: false });
    expect(updated.ok).toBe(true);
    if (updated.ok) {
      expect(updated.value.isActive).toBe(false);
    }
    expect(capturedMethod).toBe('PUT');
    expect(capturedBody).toBe('{"is_active":false}');
  });

  it('rotates webhook signing secret via POST rotate-secret', async () => {
    let seenUrl = '';
    const repo = makeRepo(async (input) => {
      seenUrl = String(input);
      return buildJsonResponse({
        ...SAMPLE_ENDPOINT_WIRE,
        verification_strategy: 'HMAC_SHA256',
        primary_secret_ref: 'secret/hmac-v2',
      });
    });

    const rotated = await repo.rotateWebhookSecret('ig_wh_01', {
      newPrimarySecretRef: 'secret/hmac-v2',
      reason: 'Quarterly rotation',
    });
    expect(rotated.ok).toBe(true);
    expect(seenUrl).toBe('https://api.integrena.local/api/v1/webhook-endpoints/ig_wh_01/rotate-secret');
  });

  it('deletes a webhook endpoint cleanly', async () => {
    let seenMethod = '';
    const repo = makeRepo(async (_input, init) => {
      seenMethod = init?.method ?? 'GET';
      return new Response(null, { status: 204 });
    });

    const deleted = await repo.deleteWebhookEndpoint('ig_wh_01');
    expect(deleted.ok).toBe(true);
    expect(seenMethod).toBe('DELETE');
  });

  it('creates a webhook event route via POST /routes', async () => {
    const repo = makeRepo(async () =>
      buildJsonResponse(SAMPLE_ENDPOINT_WIRE.event_routes[0], 201),
    );
    const created = await repo.createWebhookEventRoute('ig_wh_01', {
      eventPattern: 'mdm.remote_disconnect.requested',
      payloadSemantic: WebhookPayloadSemantic.COMMAND,
      dispatchMode: WebhookDispatchMode.START_WORKFLOW,
      targetRef: 'energy.RemoteDisconnectBatchWorkflow',
      correlationKeyPath: 'batch_id',
      priority: 10,
      isActive: true,
    });
    expect(created.ok).toBe(true);
    if (created.ok) {
      expect(created.value.eventPattern).toBe('mdm.remote_disconnect.requested');
    }
  });

  it('deletes a webhook event route cleanly', async () => {
    let seenUrl = '';
    const repo = makeRepo(async (input) => {
      seenUrl = String(input);
      return new Response(null, { status: 204 });
    });
    const deleted = await repo.deleteWebhookEventRoute('ig_wh_01', 'ig_wrt_01');
    expect(deleted.ok).toBe(true);
    expect(seenUrl).toBe(
      'https://api.integrena.local/api/v1/webhook-endpoints/ig_wh_01/routes/ig_wrt_01',
    );
  });
});
