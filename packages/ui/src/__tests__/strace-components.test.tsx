import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import {
  AttemptTabStrip,
  CopyableIdPill,
  ReplayBadge,
  ReplayPayloadDialog,
  StatusBadge,
  StatusTone,
  TraceEventTimeline,
} from '../components/strace';

describe('Platform Business Trace (strace) UI Components', () => {
  it('renders borderless arrow-separated AttemptTabStrip when multiple attempts exist', () => {
    const html = renderToStaticMarkup(
      <AttemptTabStrip
        activeAttemptId="trc_2"
        onSelectAttempt={() => undefined}
        attempts={[
          {
            id: 'trc_1',
            label: 'Attempt 1',
            subtitle: 'Original',
            tone: StatusTone.CRITICAL,
          },
          {
            id: 'trc_2',
            label: 'Attempt 2',
            subtitle: 'Delivery Retry',
            tone: StatusTone.HEALTHY,
          },
        ]}
      />,
    );

    expect(html).toContain('role="tablist"');
    expect(html).toContain('Attempt 1');
    expect(html).toContain('Attempt 2');
    expect(html).toContain('--status-healthy-fg');
    expect(html).not.toMatch(/role="tab"[^>]*rounded-md border/);
  });

  it('hides AttemptTabStrip when fewer than minAttempts exist', () => {
    const html = renderToStaticMarkup(
      <AttemptTabStrip
        activeAttemptId="trc_1"
        onSelectAttempt={() => undefined}
        attempts={[{ id: 'trc_1', label: 'Attempt 1', tone: StatusTone.HEALTHY }]}
      />,
    );

    expect(html).toBe('');
  });

  it('renders TraceEventTimeline items with structured metadata chips, raw JSON, or empty state', () => {
    const populatedHtml = renderToStaticMarkup(
      <TraceEventTimeline
        events={[
          {
            id: 'ev_1',
            label: 'Delivery Succeeded',
            actor: 'DELIVERY_WORKER',
            timestamp: 'Just now',
            tone: StatusTone.HEALTHY,
            metadataChips: [{ key: 'mdn_id', value: '<mdn-sync-1>' }],
          },
          {
            id: 'ev_2',
            label: '',
            badgeText: 'DELIVERY_FAILED',
            actor: 'Actor: EGRESS_DELIVERY_WORKER',
            timestamp: '1m ago',
            tone: StatusTone.CRITICAL,
            rawMetadataJson: '{"status": 502}',
          },
        ]}
      />,
    );

    expect(populatedHtml).toContain('Delivery Succeeded');
    expect(populatedHtml).toContain('DELIVERY_WORKER');
    expect(populatedHtml).toContain('mdn_id:');
    expect(populatedHtml).toContain('DELIVERY_FAILED');
    expect(populatedHtml).toContain('EGRESS_DELIVERY_WORKER');
    expect(populatedHtml).toContain('{&quot;status&quot;: 502}');

    const emptyHtml = renderToStaticMarkup(
      <TraceEventTimeline events={[]} emptyMessage="Nothing recorded yet." />,
    );
    expect(emptyHtml).toContain('Nothing recorded yet.');
  });

  it('exports StatusBadge, ReplayBadge, and CopyableIdPill from components/strace', () => {
    const html = renderToStaticMarkup(
      <div>
        <StatusBadge label="Delivered" tone={StatusTone.HEALTHY} />
        <ReplayBadge count={2} />
        <CopyableIdPill value="trc_abc123456" prefixLabel="Trace" truncateLength={12} />
      </div>,
    );

    expect(html).toContain('Delivered');
    expect(html).toContain('Replayed (2)');
    expect(html).toContain('Trace:');
  });

  it('exports ReplayPayloadDialog shell cleanly when closed', () => {
    const html = renderToStaticMarkup(
      <ReplayPayloadDialog
        open={false}
        onOpenChange={() => undefined}
        stages={[{ value: 'DELIVERY', label: 'Retry Delivery' }]}
        selectedStage="DELIVERY"
        onSelectStage={() => undefined}
        onSubmit={() => undefined}
      >
        <div>Editor Slot</div>
      </ReplayPayloadDialog>,
    );

    expect(html).toBe('');
  });
});
