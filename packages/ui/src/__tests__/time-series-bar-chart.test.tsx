import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import {
  TimeSeriesBarChart,
  type TimeSeriesChartMode,
} from '../components/ui/time-series-bar-chart';
import {
  computeNiceChartMax,
  formatBucketAxisLabel,
  formatBucketRangeHeading,
  formatGranularityDescriptor,
  formatLocalTimeRangeChip,
  resolveAxisLabelStep,
} from '../lib/time-series';

describe('time-series utilities', () => {
  it('computes clean Y-axis ceilings', () => {
    expect(computeNiceChartMax(0)).toBe(4);
    expect(computeNiceChartMax(7)).toBe(8);
    expect(computeNiceChartMax(14)).toBe(20);
    expect(computeNiceChartMax(73)).toBe(100);
  });

  it('formats 15m midnight axis labels with h23 00:00 clock', () => {
    expect(formatGranularityDescriptor('15m')).toEqual({ cadence: '15-minute', unit: '15m' });
    expect(formatBucketAxisLabel('2026-11-30T00:00:00Z', '15m', 'UTC')).toBe('00:00');
    expect(formatBucketAxisLabel('2026-11-30T14:00:00Z', 'hour', 'Asia/Kolkata')).toBe('19:30');
  });

  it('formats full-day UTC range headings with year', () => {
    expect(
      formatBucketRangeHeading('2026-11-30T00:00:00Z', '2026-12-01T00:00:00Z', 'day', 'UTC'),
    ).toContain('2026');
  });

  it('formats two-sided and single-bound local time range chips', () => {
    expect(
      formatLocalTimeRangeChip('2026-11-30T14:15:00Z', '2026-11-30T14:30:00Z', 'UTC'),
    ).toContain('14:15–14:30');
    expect(formatLocalTimeRangeChip('2026-11-30T14:15:00Z', undefined, 'UTC')).toContain(
      'Since Nov 30, 14:15',
    );
    expect(formatLocalTimeRangeChip(undefined, '2026-11-30T14:30:00Z', 'UTC')).toContain(
      'Before Nov 30, 14:30',
    );
  });

  it('resolves non-overlapping axis label steps per granularity', () => {
    expect(resolveAxisLabelStep(24, '15m')).toBe(4);
    expect(resolveAxisLabelStep(7, 'day')).toBe(1);
    expect(resolveAxisLabelStep(30, 'day')).toBe(5);
  });
});

describe('TimeSeriesBarChart', () => {
  const sampleModes: readonly TimeSeriesChartMode<'health' | 'category'>[] = [
    {
      value: 'health',
      label: 'Health',
      legendPlacement: 'header',
      unplottedRemainderLabel: 'in flight',
      legendItems: [
        { key: 'ok', label: 'Succeeded', colorClass: 'bg-emerald-500/85' },
        { key: 'fail', label: 'Failed', colorClass: 'bg-destructive' },
      ],
      buckets: [
        {
          startIso: '2026-11-30T14:00:00Z',
          endIso: '2026-11-30T14:15:00Z',
          total: 5,
          segments: [
            { key: 'ok', label: 'succeeded', count: 4, colorClass: 'bg-emerald-500/85' },
            { key: 'fail', label: 'failed', count: 1, colorClass: 'bg-destructive' },
          ],
        },
        {
          startIso: '2026-11-30T14:15:00Z',
          endIso: '2026-11-30T14:30:00Z',
          total: 0,
          segments: [],
        },
      ],
    },
    {
      value: 'category',
      label: 'Category',
      legendPlacement: 'footer',
      legendItems: [
        {
          key: '850',
          label: '850',
          secondaryLabel: 'Purchase Order',
          colorClass: 'bg-chart-1',
          count: 5,
          sharePct: 100,
          alertLabel: '1 failed',
          onClick: () => undefined,
        },
      ],
      buckets: [
        {
          startIso: '2026-11-30T14:00:00Z',
          endIso: '2026-11-30T14:15:00Z',
          total: 5,
          segments: [{ key: '850', label: '850', count: 5, colorClass: 'bg-chart-1' }],
        },
      ],
    },
  ];

  it('renders clickable bars as buttons and empty bars as non-interactive role=img columns', () => {
    const html = renderToStaticMarkup(
      React.createElement(TimeSeriesBarChart<'health' | 'category'>, {
        title: 'Run Volume',
        granularity: '15m',
        modes: sampleModes,
        defaultMode: 'health',
        totalUnitLabel: 'runs',
        timeZone: 'UTC',
        onSelectBucket: () => undefined,
      }),
    );

    expect(html).toContain('<section');
    expect(html).toContain('<h2');
    expect(html).toContain('Run Volume');
    expect(html).toContain('5 runs');
    expect(html).toContain('flex-col-reverse');
    expect(html).toContain('Click to inspect.');
    expect(html).toContain('role="img"');
    expect(html).not.toContain('Hover to inspect');
  });

  it('renders interactive footer chips with alert badge when footer legend mode is active', () => {
    const html = renderToStaticMarkup(
      React.createElement(TimeSeriesBarChart<'health' | 'category'>, {
        title: 'Run Volume',
        granularity: '15m',
        modes: sampleModes,
        activeMode: 'category',
        timeZone: 'UTC',
      }),
    );

    expect(html).toContain('Purchase Order');
    expect(html).toContain('100%');
    expect(html).toContain('1 failed');
    expect(html).toContain('<button');
  });

  it('renders empty state cleanly when all buckets have zero total', () => {
    const html = renderToStaticMarkup(
      React.createElement(TimeSeriesBarChart<'only'>, {
        title: 'Event Volume',
        granularity: 'hour',
        modes: [
          {
            value: 'only',
            label: 'All',
            legendItems: [],
            buckets: [
              {
                startIso: '2026-11-30T14:00:00Z',
                endIso: '2026-11-30T15:00:00Z',
                total: 0,
                segments: [],
              },
            ],
          },
        ],
        emptyTitle: 'Nothing processed yet',
        timeZone: 'UTC',
      }),
    );

    expect(html).toContain('Nothing processed yet');
    expect(html).not.toContain('breakdown mode');
  });
});
