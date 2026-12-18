import { FetchHttpClientAdapter } from '@integrena/ui/network';
import { RecordingLoggerFake } from '@integrena/ui/testing';
import { describe, expect, it } from 'vitest';
import { HttpOpsCockpitRepository } from '../adapters/http';
import {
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

describe('HttpOpsCockpitRepository Webhook Wire Contracts', () => {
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
    expect(seenUrl).toBe(
      'https://api.integrena.local/api/v1/webhook-endpoints/ig_wh_01/rotate-secret',
    );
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
