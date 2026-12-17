import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { ConnectionDetailPage } from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('ConnectionDetailPage', () => {
  it('renders Connection tab paired with the 2-phase Entities tab', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <ConnectionDetailPage connectionId="ig_con_local_sap_isu" onNavigate={onNavigate} />,
      { repository: repo },
    );

    expect(await screen.findByText('SAP IS-U Local Simulator')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'Connection' })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Entities \(1\)/ })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /Sync Runs/ })).not.toBeInTheDocument();

    const user = userEvent.setup();
    const nameInput = screen.getByLabelText('Connection Name');
    expect(nameInput).toHaveValue('SAP IS-U Local Simulator');
    await user.clear(nameInput);
    await user.type(nameInput, 'SAP IS-U Production');
    await user.click(screen.getByRole('button', { name: 'Save Changes' }));
    expect(await screen.findByText('SAP IS-U Production')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /Entities/ }));
    expect(await screen.findByText('MeterAssets')).toBeInTheDocument();
    expect(screen.getByText('Ongoing Sync (Active Entities)')).toBeInTheDocument();
    expect(screen.queryByText('Initial Sync (Pending Backfill)')).not.toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Entity' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Ongoing Sync' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Records' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Last Sync' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Action' })).toBeInTheDocument();
    expect(screen.queryByText('Sync Mode')).not.toBeInTheDocument();
    expect(screen.queryByRole('combobox')).not.toBeInTheDocument();
    expect(screen.queryByRole('switch')).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Configure' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Stop sync for MeterAssets' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Sync Now' })).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Discover Entities' }));
    expect(await screen.findByText('ServiceOrders')).toBeInTheDocument();
    expect(screen.getByText('WorkOrders')).toBeInTheDocument();
    expect(screen.getByText('Not yet supported')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Add Selected/ }));
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    expect(await screen.findByText('Initial Sync (Pending Backfill)')).toBeInTheDocument();
    expect(screen.getByText('Ongoing Sync (Active Entities)')).toBeInTheDocument();
    const initialSyncButtons = await screen.findAllByRole('button', { name: 'Initial Sync' });
    expect(initialSyncButtons.length).toBeGreaterThanOrEqual(1);
    expect(screen.queryByRole('combobox')).not.toBeInTheDocument();

    await user.click(initialSyncButtons[0]!);
    const initialDialog = await screen.findByRole('dialog');
    expect(within(initialDialog).getByText(/Initial Sync —/)).toBeInTheDocument();
    expect(within(initialDialog).getByText('All Time')).toBeInTheDocument();
    expect(within(initialDialog).getByText('Last 30 Days')).toBeInTheDocument();
    expect(
      within(initialDialog).getByRole('button', { name: 'Start Initial Sync' }),
    ).toBeInTheDocument();
    await user.click(within(initialDialog).getByRole('button', { name: 'Cancel' }));
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: 'MeterAssets' }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
    });

    await user.click(screen.getByRole('button', { name: 'Stop sync for MeterAssets' }));
    await waitFor(() => {
      expect(
        screen.queryByRole('button', { name: 'Stop sync for MeterAssets' }),
      ).not.toBeInTheDocument();
    });
    const automateButton = await screen.findByRole('button', { name: 'Automate Sync' });
    await user.click(automateButton);
    const ongoingDrawer = await screen.findByRole('dialog');
    expect(within(ongoingDrawer).getByText('Ongoing Sync — MeterAssets')).toBeInTheDocument();
    expect(within(ongoingDrawer).getByText('Scheduled Pull')).toBeInTheDocument();
    expect(within(ongoingDrawer).getByText('Real-Time Webhook')).toBeInTheDocument();
    expect(within(ongoingDrawer).getByText('Manual Only')).toBeInTheDocument();

    expect(within(ongoingDrawer).getByRole('button', { name: 'Presets' })).toBeInTheDocument();
    await user.click(within(ongoingDrawer).getByRole('button', { name: 'Custom Interval' }));
    const customAmountInput = within(ongoingDrawer).getByLabelText('Custom interval amount');
    await user.clear(customAmountInput);
    await user.type(customAmountInput, '10');
    await user.click(within(ongoingDrawer).getByRole('button', { name: 'Cron (UTC)' }));
    const cronInput = within(ongoingDrawer).getByLabelText('Cron expression (UTC)');
    expect(cronInput).toHaveValue('0 2 * * *');
    await user.click(within(ongoingDrawer).getByRole('button', { name: 'Save Ongoing Sync' }));
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    expect(await screen.findByText('Cron: 0 2 * * *')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Back to Connections/ }));
    expect(onNavigate).toHaveBeenCalledWith({ to: '/connections', tab: 'active' });
  });
});
