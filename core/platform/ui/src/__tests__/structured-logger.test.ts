import { describe, expect, it } from 'vitest';
import {
  ConsoleJsonLogSink,
  LogLevel,
  StructuredJsonLoggerAdapter,
  type StructuredLogEntry,
} from '../observability';

describe('StructuredJsonLoggerAdapter', () => {
  it('binds immutable context attributes and emits structured JSON payloads without string interpolation', () => {
    const captured: StructuredLogEntry[] = [];
    const rootLogger = new StructuredJsonLoggerAdapter({
      sink: {
        emit: (entry) => {
          captured.push(entry);
        },
      },
      clock: () => '2026-10-29T09:00:00.000Z',
    });

    const orgUnitLogger = rootLogger.bind({ product: 'ops', org_unit_id: 'div_north' });
    orgUnitLogger.info('ops_workspace.mounted', { route: '/lineage' });
    orgUnitLogger.error('ops_replay.failed', { trace_id: 'ig_trc_99', status: 422 });

    expect(captured).toEqual([
      {
        timestamp: '2026-10-29T09:00:00.000Z',
        level: LogLevel.INFO,
        event: 'ops_workspace.mounted',
        attributes: {
          product: 'ops',
          org_unit_id: 'div_north',
          route: '/lineage',
        },
      },
      {
        timestamp: '2026-10-29T09:00:00.000Z',
        level: LogLevel.ERROR,
        event: 'ops_replay.failed',
        attributes: {
          product: 'ops',
          org_unit_id: 'div_north',
          trace_id: 'ig_trc_99',
          status: 422,
        },
      },
    ]);
  });

  it('routes DEBUG, INFO, WARN, and ERROR entries through ConsoleJsonLogSink', () => {
    const bucket: Record<string, string[]> = { debug: [], info: [], warn: [], error: [] };
    const sink = new ConsoleJsonLogSink({
      debug: (msg) => bucket.debug?.push(msg),
      info: (msg) => bucket.info?.push(msg),
      warn: (msg) => bucket.warn?.push(msg),
      error: (msg) => bucket.error?.push(msg),
    });
    const logger = new StructuredJsonLoggerAdapter({
      sink,
      bindings: { product: 'ip', ignored: undefined },
    });

    logger.debug('cache.hit', { key: 'k1', skip: undefined });
    logger.info('sync.started', { stream: 'meters' });
    logger.warn('sync.retrying', { attempt: 2 });
    logger.error('sync.exhausted', { status: 503 });

    expect(bucket.debug).toHaveLength(1);
    expect(bucket.info).toHaveLength(1);
    expect(bucket.warn).toHaveLength(1);
    expect(bucket.error).toHaveLength(1);
  });
});
