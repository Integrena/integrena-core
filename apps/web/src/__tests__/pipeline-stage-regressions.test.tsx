import {
  formatLocalTime,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusTone,
} from '@integrena/ui';
import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  CanonicalSyncEntityType,
  DeliveryStatus,
  DeliveryTransport,
  PlatformCapability,
  SyncFromWindow,
  SyncMode,
  SyncStrategy,
} from '../domain';
import { DeliveryDetailPage } from '../presentation/pages';
import {
  computeNextSyncLabel,
  InboundStageView,
  mapOpsStatusTone,
  OutboundStageView,
  parseScheduleToDraft,
  PipelineProgressStepper,
  RecordPipelinePanel,
  serializeScheduleDraft,
} from '../presentation/shared';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Pipeline Stage & Formatting Regressions', () => {
  it('maps REJECTED_UNMAPPED_ROUTE to CRITICAL tone and failed inbound pipeline step', () => {
    expect(mapOpsStatusTone('REJECTED_UNMAPPED_ROUTE')).toBe(StatusTone.CRITICAL);
    expect(mapOpsStatusTone('QUARANTINED')).toBe(StatusTone.CRITICAL);

    renderWithCockpit(
      <RecordPipelinePanel
        rawEvent={{
          id: 'ig_raw_001',
          sourceSystem: 'oracle-mdm',
          eventType: 'unknown.event',
          status: 'REJECTED_UNMAPPED_ROUTE',
          payloadSha256: 'abc123def456',
          payloadBytes: 128,
          receivedAtUtc: '2026-12-08T12:00:00Z',
          correlationId: 'corr-1',
          bronzeUri: null,
        }}
        deliveries={[]}
        onNavigate={vi.fn()}
      />,
    );

    const inboundTab = screen.getByRole('tab', { name: /Inbound \(failed\)/i });
    expect(inboundTab).toBeInTheDocument();
  });

  it('shows ops:replay_admin in OutboundStageView replay tooltip and avoids duplicate Replay buttons on DeliveryDetailPage', async () => {
    renderWithCockpit(
      <OutboundStageView
        deliveries={[
          {
            id: 'ig_dlv_fail_1',
            targetSystem: 'utility_oms',
            transport: DeliveryTransport.REST,
            status: DeliveryStatus.FAILED,
            externalAckId: null,
            httpStatusCode: 503,
            errorCode: 'OMS_503',
            idempotencyKey: 'idem-1',
            sourceRefType: 'METER_EVENT',
            sourceRefId: 'ig_mev_1',
            correlationId: 'corr-1',
            attemptCount: 3,
            recordCount: 1,
            payloadSha256: 'abc',
            errorDetail: 'Service Unavailable',
            outboundPayloadUri: null,
            requestPayloadJson: null,
            responsePayloadJson: null,
            createdAtUtc: '2026-12-08T12:00:00Z',
            deliveredAtUtc: null,
          },
        ]}
        canReplay={false}
        onReplayDelivery={vi.fn()}
      />,
    );

    const replayBtn = screen.getByRole('button', { name: 'Replay Delivery' });
    expect(replayBtn).toBeDisabled();
    expect(replayBtn).toHaveAttribute(
      'title',
      expect.stringContaining(PlatformCapability.OPS_REPLAY_ADMIN),
    );

    const repo = new InMemoryOpsCockpitRepository();
    const { container } = renderWithCockpit(
      <DeliveryDetailPage deliveryId="ig_dlv_01J9DLV0001" onNavigate={vi.fn()} />,
      { repository: repo },
    );
    await waitFor(() => {
      const buttons = container.querySelectorAll('button');
      const replayButtons = Array.from(buttons).filter((btn) =>
        btn.textContent?.includes('Replay Delivery'),
      );
      expect(replayButtons.length).toBe(1);
    });
  });

  it('supports WAI-ARIA arrow and Home/End keyboard navigation in PipelineProgressStepper', async () => {
    const onSelectStep = vi.fn();
    renderWithCockpit(
      <PipelineProgressStepper
        steps={[
          { id: 'inbound', label: 'Inbound', subtitle: 'ok', state: 'completed' },
          { id: 'workflow', label: 'Workflow', subtitle: 'ok', state: 'completed' },
          { id: 'outbound', label: 'Outbound', subtitle: 'ok', state: 'completed' },
        ]}
        activeStepId="inbound"
        onSelectStep={onSelectStep}
      />,
    );

    const user = userEvent.setup();
    const inboundTab = screen.getByRole('tab', { name: /1\. Inbound/i });
    inboundTab.focus();
    await user.keyboard('{ArrowRight}');
    expect(onSelectStep).toHaveBeenCalledWith('workflow');

    await user.keyboard('{End}');
    expect(onSelectStep).toHaveBeenCalledWith('outbound');

    await user.keyboard('{Home}');
    expect(onSelectStep).toHaveBeenCalledWith('inbound');
  });

  it('formats local and UTC timestamps and relative times cleanly', () => {
    expect(formatUtcTimestamp(null)).toBe('—');
    expect(formatUtcTimestamp('not-a-date')).toBe('—');
    expect(formatUtcTimestamp('2026-12-15T14:19:22.000Z')).toBe('2026-12-15 14:19:22 UTC');
    expect(formatLocalTimestamp('2026-12-15T14:19:22.000Z')).toMatch(
      /^\d{2} [A-Z][a-z]{2} 2026, \d{2}:\d{2}:\d{2}$/,
    );
    expect(formatLocalTime('2026-12-15T14:19:22.000Z')).toMatch(/^\d{2}:\d{2}:\d{2}$/);
    const nowMs = Date.parse('2026-12-15T14:25:00Z');
    expect(formatRelativeTime('2026-12-15T14:24:40Z', nowMs)).toBe('just now');
    expect(formatRelativeTime('2026-12-15T14:20:00Z', nowMs)).toBe('5m ago');
    expect(formatRelativeTime('2026-12-15T12:25:00Z', nowMs)).toBe('2h ago');
  });

  it('parses, validates, and computes same-day vs future-day sync schedules', () => {
    const cronDraft = parseScheduleToDraft('*/10 * * * *');
    expect(cronDraft.mode).toBe('cron');
    expect(serializeScheduleDraft(cronDraft)).toEqual({ ok: true, value: '*/10 * * * *' });

    const invalidCron = serializeScheduleDraft({ ...cronDraft, cronExpression: '99 * * * *' });
    expect(invalidCron.ok).toBe(false);

    const baseEntity = {
      id: 'ig_ent_sched_1',
      connectionId: 'ig_con_1',
      sourceEntityName: 'MeterAssets',
      canonicalEntityType: CanonicalSyncEntityType.METER_ASSET,
      isEnabled: true,
      syncMode: SyncMode.SCHEDULED,
      syncStrategy: SyncStrategy.INCREMENTAL,
      syncFrom: SyncFromWindow.ALL,
      syncFromAtUtc: null,
      scheduleInterval: '24h',
      temporalScheduleId: null,
      checkpointCursor: null,
      lastSyncedAtUtc: '2026-12-15T10:00:00Z',
      lastSyncStatus: null,
      totalRecordsSynced: 10,
      entitySchema: {},
      createdAtUtc: '2026-12-10T00:00:00Z',
      updatedAtUtc: '2026-12-15T10:00:00Z',
    };
    const nextDayLabel = computeNextSyncLabel(baseEntity, Date.parse('2026-12-15T10:05:00Z'));
    expect(nextDayLabel).toMatch(/^Next \d{2} [A-Z][a-z]{2} 2026, \d{2}:\d{2}:\d{2}$/);
  });

  it('scopes InboundStageView batch payload by externalEventId and falls back from topic to sourceTopic', async () => {
    renderWithCockpit(
      <InboundStageView
        recordFocusId="ig_mev_2"
        recordFocusExternalId="HES-EV-002"
        rawEvent={{
          id: 'ig_raw_batch_1',
          sourceSystem: 'landis_gyr',
          eventType: 'stream:energy.outages.realtime',
          status: 'NORMALIZED',
          payloadSha256: 'a'.repeat(64),
          payloadBytes: 512,
          bronzeUri: null,
          correlationId: 'batch-1',
          httpStatusCode: 200,
          receivedAtUtc: '2026-12-08T12:00:00Z',
          requestPayloadJson: {
            batchId: 'batch-1',
            topic: 'energy.outages.realtime',
            events: [
              { externalEventId: 'HES-EV-001', meterSerial: 'M-100' },
              { externalEventId: 'HES-EV-002', meterSerial: 'M-200' },
            ],
          },
          responsePayloadJson: null,
        }}
      />,
    );

    expect(screen.getByText('Scoped to this record')).toBeInTheDocument();
    expect(screen.getByText(/"sourceTopic": "energy\.outages\.realtime"/)).toBeInTheDocument();
    expect(screen.getByText(/"meterSerial": "M-200"/)).toBeInTheDocument();
    expect(screen.queryByText(/"meterSerial": "M-100"/)).not.toBeInTheDocument();

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: /Show full batch payload \(2\)/i }));
    expect(screen.getByText(/"meterSerial": "M-100"/)).toBeInTheDocument();
  });

  it('scopes OutboundStageView batch payloads across events and meterEvents arrays by meterEventId/externalEventId', () => {
    for (const arrayKey of ['events', 'meterEvents'] as const) {
      const { unmount } = renderWithCockpit(
        <OutboundStageView
          recordFocusId="ig_mev_2"
          recordFocusExternalId="HES-EV-002"
          deliveries={[
            {
              id: 'ig_dlv_ev_1',
              targetSystem: 'oms',
              transport: DeliveryTransport.REST,
              status: DeliveryStatus.DELIVERED,
              externalAckId: 'oms-ack-1',
              httpStatusCode: 202,
              errorCode: null,
              sourceRefType: 'METER_EVENT_CLUSTER',
              sourceRefId: 'FDR-1',
              correlationId: 'corr-1',
              requestPayloadJson: {
                clusterRefId: 'FDR-1',
                [arrayKey]: [
                  { meterEventId: 'ig_mev_1', externalEventId: 'HES-EV-001', meterSerial: 'M-100' },
                  { meterEventId: 'ig_mev_2', externalEventId: 'HES-EV-002', meterSerial: 'M-200' },
                ],
              },
              responsePayloadJson: { ackId: 'oms-ack-1' },
            },
          ]}
        />,
      );

      expect(screen.getByText('Scoped to this record')).toBeInTheDocument();
      expect(screen.getByText(/"meterSerial": "M-200"/)).toBeInTheDocument();
      expect(screen.queryByText(/"meterSerial": "M-100"/)).not.toBeInTheDocument();
      unmount();
    }
  });
});
