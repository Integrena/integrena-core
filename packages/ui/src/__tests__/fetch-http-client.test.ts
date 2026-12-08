import { describe, expect, it } from 'vitest';
import { FetchHttpClientAdapter } from '../network/fetch-http-client';
import { ApiErrorCode } from '../network/ports';

interface RecordedFetchCall {
  readonly url: string;
  readonly init: RequestInit | undefined;
}

function resolveInputUrl(input: RequestInfo | URL): string {
  if (typeof input === 'string') {
    return input;
  }
  if (input instanceof URL) {
    return input.toString();
  }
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
    if (!handler) {
      throw new Error('No queued Response configured for FakeFetch');
    }
    return handler();
  };

  return { fetchImpl, calls };
}

describe('FetchHttpClientAdapter', () => {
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

  it('returns structured Result error (without throwing) on 409, 422, and 429 Retry-After', async () => {
    const transport = createQueuedFetch([
      async () =>
        new Response(
          JSON.stringify({
            error_code: 'DUPLICATE_FINGERPRINT',
            message: 'Connection with identical credentials already exists',
          }),
          { status: 409, headers: { 'X-Correlation-ID': 'corr_991' } },
        ),
      async () =>
        new Response(
          JSON.stringify({
            detail: [{ loc: ['body', 'modified_payload'], msg: 'Object required' }],
          }),
          { status: 422 },
        ),
      async () =>
        new Response(JSON.stringify({ detail: 'Rate limit exceeded' }), {
          status: 429,
          headers: { 'Retry-After': '15' },
        }),
    ]);

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      fetchImpl: transport.fetchImpl,
    });

    const conflict = await client.post('/ip/connections', {});
    expect(conflict).toEqual({
      ok: false,
      error: {
        code: ApiErrorCode.CONFLICT,
        status: 409,
        serverCode: 'DUPLICATE_FINGERPRINT',
        message: 'Connection with identical credentials already exists',
        correlationId: 'corr_991',
        retryAfterSeconds: undefined,
        fieldErrors: undefined,
      },
    });

    const validation = await client.post('/ip/transactions/trc_1/modify-and-replay', {});
    expect(validation.ok).toBe(false);
    if (!validation.ok) {
      expect(validation.error.code).toBe(ApiErrorCode.VALIDATION_ERROR);
      expect(validation.error.status).toBe(422);
      expect(validation.error.fieldErrors).toEqual({
        modified_payload: 'Object required',
      });
    }

    const rateLimited = await client.post('/ip/connections/check', {});
    expect(rateLimited.ok).toBe(false);
    if (!rateLimited.ok) {
      expect(rateLimited.error.code).toBe(ApiErrorCode.RATE_LIMITED);
      expect(rateLimited.error.retryAfterSeconds).toBe(15);
    }
  });

  it('maps caller AbortSignal cancellation to NETWORK_ABORTED Result without throwing', async () => {
    const abortController = new AbortController();
    abortController.abort();

    const transport = createQueuedFetch([
      async () => {
        throw new DOMException('The operation was aborted.', 'AbortError');
      },
    ]);

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      fetchImpl: transport.fetchImpl,
    });

    const result = await client.get('/ip/transactions/search', {
      signal: abortController.signal,
    });

    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe(ApiErrorCode.NETWORK_ABORTED);
      expect(result.error.status).toBe(0);
    }
  });

  it('summarizes FastAPI 422 array detail into problem.message alongside fieldErrors', async () => {
    const transport = createQueuedFetch([
      async () =>
        new Response(
          JSON.stringify({
            detail: [{ loc: ['query', 'status'], msg: 'Input should be RUNNING or COMPLETED' }],
          }),
          { status: 422, headers: { 'Content-Type': 'application/json' } },
        ),
    ]);

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      fetchImpl: transport.fetchImpl,
    });

    const result = await client.get('/extractions');
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe(ApiErrorCode.VALIDATION_ERROR);
      expect(result.error.message).toBe('status: Input should be RUNNING or COMPLETED');
      expect(result.error.fieldErrors?.status).toBe('Input should be RUNNING or COMPLETED');
    }
  });

  it('captures setup failure inside request() returning err(problem) without throwing', async () => {
    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      getToken: () => {
        throw new Error('Keychain token read failure');
      },
    });

    const result = await client.get('/protected-route');
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe(ApiErrorCode.NETWORK_FAILURE);
      expect(result.error.message).toContain('Keychain token read failure');
    }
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

      const capturedCall = transport.calls[0];
      const headers = new Headers(capturedCall?.init?.headers);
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

  it('emits 401 telemetry before invoking onUnauthorized and preserves 401 problem if callback throws', async () => {
    const events: string[] = [];
    const logger = {
      debug: () => undefined,
      info: () => undefined,
      warn: () => undefined,
      error: (event: string) => {
        events.push(event);
      },
      bind: () => logger,
    };
    const transport = createQueuedFetch([
      async () =>
        new Response(JSON.stringify({ message: 'Session expired' }), {
          status: 401,
          headers: { 'Content-Type': 'application/json' },
        }),
    ]);

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      fetchImpl: transport.fetchImpl,
      logger,
      onUnauthorized: () => {
        events.push('onUnauthorized');
        throw new Error('OIDC redirect failed');
      },
    });

    const result = await client.get('/ip/dashboard');
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe(ApiErrorCode.UNAUTHORIZED);
      expect(result.error.status).toBe(401);
      expect(result.error.message).toBe('Session expired');
    }
    expect(events).toEqual([
      'http_request.failed',
      'onUnauthorized',
      'http_request.on_unauthorized_failed',
    ]);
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

  it('short-circuits pre-aborted AbortSignal without invoking fetch transport', async () => {
    const controller = new AbortController();
    controller.abort();
    const transport = createQueuedFetch([
      async () => new Response(JSON.stringify({ ok: true }), { status: 200 }),
    ]);

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      fetchImpl: transport.fetchImpl,
    });

    const result = await client.get('/ip/dashboard', { signal: controller.signal });
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe(ApiErrorCode.NETWORK_ABORTED);
      expect(result.error.status).toBe(0);
    }
    expect(transport.calls).toHaveLength(0);
  });

  it('classifies cross-realm TimeoutError as NETWORK_ABORTED', async () => {
    const transport = createQueuedFetch([
      async () => {
        const err = new Error('The operation timed out');
        err.name = 'TimeoutError';
        throw err;
      },
    ]);

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      fetchImpl: transport.fetchImpl,
    });

    const result = await client.get('/ip/dashboard');
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe(ApiErrorCode.NETWORK_ABORTED);
      expect(result.error.status).toBe(0);
    }
  });

  it('catches async rejecting onUnauthorized callback and preserves 401 Result', async () => {
    const loggedEvents: string[] = [];
    const logger = {
      debug: () => undefined,
      info: () => undefined,
      warn: () => undefined,
      error: (event: string) => {
        loggedEvents.push(event);
      },
      bind: () => logger,
    };
    const transport = createQueuedFetch([
      async () =>
        new Response(JSON.stringify({ message: 'Token expired' }), {
          status: 401,
          headers: { 'Content-Type': 'application/json' },
        }),
    ]);

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local/api/v1',
      fetchImpl: transport.fetchImpl,
      logger,
      onUnauthorized: async () => {
        throw new Error('Async OIDC logout failed');
      },
    });

    const result = await client.get('/ip/dashboard');
    await Promise.resolve();
    await Promise.resolve();

    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe(ApiErrorCode.UNAUTHORIZED);
      expect(result.error.status).toBe(401);
    }
    expect(loggedEvents).toContain('http_request.on_unauthorized_failed');
  });
});
