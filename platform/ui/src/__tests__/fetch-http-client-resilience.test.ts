import { describe, expect, it } from 'vitest';
import { FetchHttpClientAdapter } from '../network/fetch-http-client';
import { ApiErrorCode } from '../network/ports';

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

describe('FetchHttpClientAdapter Error Mapping & Resilience', () => {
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
      expect(validation.error.fieldErrors).toEqual({ modified_payload: 'Object required' });
    }

    const rateLimited = await client.post('/ip/connections/check', {});
    expect(rateLimited.ok).toBe(false);
    if (!rateLimited.ok) {
      expect(rateLimited.error.code).toBe(ApiErrorCode.RATE_LIMITED);
      expect(rateLimited.error.retryAfterSeconds).toBe(15);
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

    const result = await client.get('/ip/transactions/search', { signal: abortController.signal });
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe(ApiErrorCode.NETWORK_ABORTED);
      expect(result.error.status).toBe(0);
    }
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
