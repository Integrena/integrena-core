import { describe, expect, it } from 'vitest';
import { FetchHttpClientAdapter } from '../network/fetch-http-client';

interface RecordedFetchCall {
  readonly url: string;
  readonly init: RequestInit | undefined;
}

function resolveInputUrl(input: RequestInfo | URL): string {
  if (typeof input === 'string') return input;
  if (input instanceof URL) return input.toString();
  return input.url;
}

function createQueuedFetch(handlers: ReadonlyArray<() => Promise<Response>>): {
  readonly fetchImpl: typeof fetch;
  readonly calls: RecordedFetchCall[];
} {
  const calls: RecordedFetchCall[] = [];
  let cursor = 0;

  const fetchImpl: typeof fetch = async (input, init) => {
    calls.push({ url: resolveInputUrl(input), init });
    const handler = handlers[cursor] ?? handlers[handlers.length - 1];
    cursor += 1;
    if (!handler) throw new Error('No queued Response configured for FakeFetch');
    return handler();
  };

  return { fetchImpl, calls };
}

describe('FetchHttpClientAdapter Requests & Payloads', () => {
  it('executes GET with filtered query params and dynamic Bearer token without Idempotency-Key', async () => {
    const transport = createQueuedFetch([
      async () =>
        new Response(JSON.stringify({ items: ['mtr-700'] }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        }),
    ]);

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1/',
      getToken: () => 'tok_live_123',
      fetchImpl: transport.fetchImpl,
    });

    const result = await client.get<{ items: string[] }>('/ip/catalog/apps', {
      params: { category: 'energy', search: undefined, limit: 25 },
    });

    expect(result).toEqual({ ok: true, value: { items: ['mtr-700'] } });
    expect(transport.calls).toHaveLength(1);
    const firstCall = transport.calls[0];
    expect(firstCall?.url).toBe(
      'https://api.integrena.local/api/v1/ip/catalog/apps?category=energy&limit=25',
    );
    const headers = new Headers(firstCall?.init?.headers);
    expect(headers.get('Authorization')).toBe('Bearer tok_live_123');
    expect(headers.get('Idempotency-Key')).toBeNull();
  });

  it('injects automatic UUID Idempotency-Key on POST/PUT/PATCH/DELETE and preserves caller override', async () => {
    const transport = createQueuedFetch([
      async () => new Response(JSON.stringify({ accepted: true }), { status: 202 }),
      async () => new Response(JSON.stringify({ accepted: true }), { status: 202 }),
    ]);

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      fetchImpl: transport.fetchImpl,
    });

    await client.post('/ip/connections', { app_id: 'itron' });
    await client.post(
      '/ip/connections',
      { app_id: 'itron' },
      { idempotencyKey: 'idem_explicit_key_001' },
    );

    const firstHeaders = new Headers(transport.calls[0]?.init?.headers);
    const secondHeaders = new Headers(transport.calls[1]?.init?.headers);
    expect(firstHeaders.get('Idempotency-Key')).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i,
    );
    expect(secondHeaders.get('Idempotency-Key')).toBe('idem_explicit_key_001');
  });

  it('handles 204 No Content cleanly without JSON parsing errors', async () => {
    const transport = createQueuedFetch([async () => new Response(null, { status: 204 })]);
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      fetchImpl: transport.fetchImpl,
    });

    const result = await client.delete<void>('/ip/connections/ip_conn_123');
    expect(result).toEqual({ ok: true, value: undefined });
  });

  it('generates valid Idempotency-Key via fallback when crypto.randomUUID is undefined', async () => {
    const originalDescriptor = Object.getOwnPropertyDescriptor(crypto, 'randomUUID');
    try {
      Object.defineProperty(crypto, 'randomUUID', {
        value: undefined,
        configurable: true,
        writable: true,
      });

      const transport = createQueuedFetch([
        async () =>
          new Response(JSON.stringify({ created: true }), {
            status: 201,
            headers: { 'Content-Type': 'application/json' },
          }),
      ]);

      const client = new FetchHttpClientAdapter({
        baseUrl: 'https://api.integrena.local/api/v1',
        fetchImpl: transport.fetchImpl,
      });

      const result = await client.post('/items', { name: 'fallback-test' });
      expect(result.ok).toBe(true);
      const headers = new Headers(transport.calls[0]?.init?.headers);
      const idempotencyKey = headers.get('Idempotency-Key');
      expect(idempotencyKey).toBeTruthy();
      expect(idempotencyKey).toMatch(
        /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
      );
    } finally {
      if (originalDescriptor) {
        Object.defineProperty(crypto, 'randomUUID', originalDescriptor);
      }
    }
  });

  it('passes native FormData, URLSearchParams, and raw string bodies through without forcing JSON', async () => {
    const transport = createQueuedFetch([
      async () => new Response(JSON.stringify({ ok: true }), { status: 200 }),
      async () => new Response(JSON.stringify({ ok: true }), { status: 200 }),
      async () => new Response(JSON.stringify({ ok: true }), { status: 200 }),
    ]);

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      fetchImpl: transport.fetchImpl,
    });

    const formData = new FormData();
    formData.append('file', 'content');
    const urlParams = new URLSearchParams({ grant_type: 'client_credentials' });

    await client.post('/upload', formData);
    await client.post('/oauth/token', urlParams);
    await client.post('/raw-payload', '<IntervalReading />', {
      headers: { 'Content-Type': 'text/plain' },
    });

    expect(transport.calls[0]?.init?.body).toBe(formData);
    expect(new Headers(transport.calls[0]?.init?.headers).get('Content-Type')).toBeNull();
    expect(transport.calls[1]?.init?.body).toBe(urlParams);
    expect(new Headers(transport.calls[1]?.init?.headers).get('Content-Type')).toBeNull();
    expect(transport.calls[2]?.init?.body).toBe('<IntervalReading />');
    expect(new Headers(transport.calls[2]?.init?.headers).get('Content-Type')).toBe('text/plain');
  });
});
