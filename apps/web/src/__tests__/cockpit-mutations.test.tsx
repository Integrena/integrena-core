import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  DeliveriesPage,
  ExtractionDetailPage,
  LineageSearchPage,
  QuarantineWorkbenchPage,
} from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Energy Operations Cockpit audited mutations', () => {
  it('executes audited Stage 0 slice replay after requiring an incident reason', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    renderWithCockpit(<ExtractionDetailPage jobId="ig_job_01J9EXT0001" onBack={vi.fn()} />, {
      repository: repo,
    });

    await screen.findByText('HES_TIMEOUT');
    const user = userEvent.setup({ delay: null });
    const replayButtons = screen.getAllByRole('button', { name: 'Replay Slice' });
    await user.click(replayButtons[1]!);

    const reasonBox = await screen.findByLabelText(/Audit Reason/);
    await user.type(reasonBox, 'INC-51002: HES recovered after timeout');
    await user.click(screen.getByRole('button', { name: 'Queue Audited Slice Replay' }));

    await waitFor(() => {
      expect(repo.lastSliceReplayCall).toEqual({
        jobId: 'ig_job_01J9EXT0001',
        sliceId: 'ig_slc_01J9SLC0002',
        reason: 'INC-51002: HES recovered after timeout',
      });
    });
  });

  it('executes audited Stage 2 quarantine reprocess for selected AMI batch', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    renderWithCockpit(<QuarantineWorkbenchPage />, { repository: repo });

    await screen.findByText('UNKNOWN_METER_ASSET');
    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: 'Reprocess Quarantine' }));

    const reasonBox = await screen.findByLabelText(/Audit Reason/);
    await user.type(reasonBox, 'INC-51003: Meter M-100 enrolled in registry');
    await user.click(screen.getByRole('button', { name: 'Start Audited Reprocess' }));

    await waitFor(() => {
      expect(repo.lastReprocessCall).toEqual({
        batchId: 'ig_bat_01J9AMI0001',
        reason: 'INC-51003: Meter M-100 enrolled in registry',
      });
    });
  });

  it('executes audited Stage 3 delivery replay with optional idempotency key', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    renderWithCockpit(<DeliveriesPage />, { repository: repo });

    await screen.findByText('MDM_UPSTREAM_503');
    const user = userEvent.setup({ delay: null });
    const replayButtons = screen.getAllByRole('button', { name: 'Replay' });
    await user.click(replayButtons[0]!);

    await user.type(await screen.findByLabelText(/Audit Reason/), 'INC-51004: MDM online');
    await user.type(screen.getByLabelText(/Idempotency Key/), 'idem-51004-a');
    await user.click(screen.getByRole('button', { name: 'Trigger Audited Replay' }));

    await waitFor(() => {
      expect(repo.lastDeliveryReplayCall).toEqual({
        deliveryId: 'ig_dlv_01J9DLV0001',
        reason: 'INC-51004: MDM online',
        idempotencyKey: 'idem-51004-a',
      });
    });
  });

  it('previews surgical replay blast radius and executes audited replay from LineageSearchPage', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    renderWithCockpit(<LineageSearchPage initialQuery="M-100" onOpenJob={vi.fn()} />, {
      repository: repo,
    });

    await screen.findByText('Outbound delivery to oracle_mdm failed (HTTP 503)');
    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: 'Replay Egress' }));

    // Execute must remain disabled until Step 1 Dry-Run Preview completes
    expect(screen.getByRole('button', { name: 'Execute Audited Replay' })).toBeDisabled();

    // Step 1: Dry-run impact preview
    await user.click(await screen.findByRole('button', { name: 'Preview Impact' }));
    expect(await screen.findByText('Dry-Run Impact Summary')).toBeInTheDocument();
    expect(screen.getByText('DELIVERS TO EGRESS')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Execute Audited Replay' })).toBeEnabled();

    // Step 2: Audited execution (correlationId must come from trace metadata, never raw query "M-100")
    await user.type(screen.getByLabelText(/Audit Reason/), 'INC-51005: Approved egress replay');
    await user.click(screen.getByRole('button', { name: 'Execute Audited Replay' }));

    await waitFor(() => {
      expect(repo.lastSurgicalExecuteCall?.targetId).toBe('ig_dlv_01J9DLV0001');
      expect(repo.lastSurgicalExecuteCall?.reason).toBe('INC-51005: Approved egress replay');
      expect(repo.lastSurgicalExecuteCall?.correlationId).toBe('corr-ami-20261208-01');
      expect(repo.lastSurgicalExecuteCall?.idempotencyKey).toBeTruthy();
    });
  });
});
