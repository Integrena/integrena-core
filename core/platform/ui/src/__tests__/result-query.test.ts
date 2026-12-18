import { describe, expect, it } from 'vitest';
import {
  ApiErrorCode,
  err,
  FetchHttpClientAdapter,
  ok,
  projectPlatformResultQuery,
  recordPlatformMutationOutcome,
  resultQueryStaleTime,
} from '../network';
import { RecordingLoggerFake } from '../testing';

describe('Result query projection & staleTime helpers', () => {
  it('synthesizes fallback ApiProblem when queryFn throws unexpectedly', () => {
    const view = projectPlatformResultQuery({
      data: undefined,
      error: new Error('Unexpected storage crash'),
      isLoading: false,
      isFetching: false,
      isError: true,
      refetch: async () => undefined,
    });

    expect(view.isError).toBe(true);
    expect(view.problem?.code).toBe(ApiErrorCode.NETWORK_FAILURE);
    expect(view.problem?.message).toBe('Unexpected storage crash');
  });

  it('returns 0 staleTime on transient errors, Retry-After on 429, and freshMs on 403/ok', () => {
    const staleFn = resultQueryStaleTime<string>(30_000);

    expect(staleFn({ state: { data: ok('valid') } })).toBe(30_000);
    expect(
      staleFn({
        state: {
          data: err({ code: ApiErrorCode.SERVER_ERROR, status: 503, message: 'Unavailable' }),
        },
      }),
    ).toBe(0);
    expect(
      staleFn({
        state: {
          data: err({
            code: ApiErrorCode.RATE_LIMITED,
            status: 429,
            message: 'Slow down',
            retryAfterSeconds: 45,
          }),
        },
      }),
    ).toBe(45_000);
    expect(
      staleFn({
        state: {
          data: err({ code: ApiErrorCode.FORBIDDEN, status: 403, message: 'Denied' }),
        },
      }),
    ).toBe(30_000);
  });

  it('records structured telemetry via recordPlatformMutationOutcome', () => {
    const logger = new RecordingLoggerFake();
    expect(recordPlatformMutationOutcome(logger, 'replay.execute', ok({ id: '1' }))).toBe(true);
    expect(
      recordPlatformMutationOutcome(
        logger,
        'replay.execute',
        err({ code: ApiErrorCode.CONFLICT, status: 409, message: 'Already delivered' }),
      ),
    ).toBe(false);
    expect(logger.entries).toHaveLength(2);
    expect(logger.entries[0]?.event).toBe('replay.execute.succeeded');
    expect(logger.entries[1]?.event).toBe('replay.execute.failed');
  });

  it('injects X-Org-Unit-Id, preserves nested 422 field paths, and keeps X-Correlation-ID on SCHEMA_DRIFT', async () => {
    const capturedHeaders: Headers[] = [];
    const responses = [
      new Response(
        JSON.stringify({
          detail: [
            { loc: ['body', 'source', 'url'], msg: 'Invalid URL' },
            { loc: ['body', 'target', 'url'], msg: 'Required' },
          ],
        }),
        { status: 422, headers: { 'Content-Type': 'application/json' } },
      ),
      new Response('<<<invalid-json>>>', {
        status: 200,
        headers: { 'X-Correlation-ID': 'corr-drift-77' },
      }),
    ];
    let idx = 0;

    const client = new FetchHttpClientAdapter({
      baseUrl: 'https://api.integrena.local',
      getToken: () => '  tok-abc  ',
      getOrgUnitId: () => ' div_north ',
      fetchImpl: async (_input, init) => {
        capturedHeaders.push(new Headers(init?.headers));
        return responses[idx++]!;
      },
    });

    const validationRes = await client.post('/api/v1/replay/preview', {});
    expect(validationRes.ok).toBe(false);
    if (!validationRes.ok) {
      expect(validationRes.error.message).toBe('source.url: Invalid URL');
      expect(validationRes.error.fieldErrors).toEqual({
        'source.url': 'Invalid URL',
        'target.url': 'Required',
      });
    }
    expect(capturedHeaders[0]?.get('Authorization')).toBe('Bearer tok-abc');
    expect(capturedHeaders[0]?.get('X-Org-Unit-Id')).toBe('div_north');

    const driftRes = await client.get('/api/v1/health/overview');
    expect(driftRes.ok).toBe(false);
    if (!driftRes.ok) {
      expect(driftRes.error.code).toBe(ApiErrorCode.SCHEMA_DRIFT);
      expect(driftRes.error.correlationId).toBe('corr-drift-77');
    }
  });
});
