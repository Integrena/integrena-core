import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  ConnectionDetailPage,
  ConnectionsHealthPage,
  CreateConnectionPage,
} from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Phase 7C Connections Hub & Master Data Sync UI', () => {
  it('renders Active Connections cards and switches to Connector Directory cards', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<ConnectionsHealthPage onNavigate={onNavigate} />);

    expect(await screen.findByText('SAP IS-U Local Simulator')).toBeInTheDocument();
    expect(screen.getByText('Landis+Gyr Command Center (North)')).toBeInTheDocument();

    const user = userEvent.setup();
    await user.click(screen.getByRole('tab', { name: /Connector Directory/ }));
    expect(await screen.findByText('SAP IS-U / S/4HANA Utilities ERP')).toBeInTheDocument();
    expect(screen.getByText('Oracle Utilities Meter Data Management')).toBeInTheDocument();

    const connectButtons = screen.getAllByRole('button', { name: 'Connect' });
    expect(connectButtons.length).toBeGreaterThanOrEqual(2);
    await user.click(connectButtons[0]!);
    expect(onNavigate).toHaveBeenCalledWith({ to: '/connections/new', vendor: 'landis_gyr' });
  });

  it('creates a new utility connection via CreateConnectionPage using secret_ref only', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(<CreateConnectionPage initialVendor="sap_isu" onNavigate={onNavigate} />, {
      repository: repo,
    });

    await waitFor(() => {
      expect(screen.getByLabelText('Connection Name')).toHaveValue(
        'SAP IS-U / S/4HANA Utilities ERP',
      );
    });

    const user = userEvent.setup();
    await user.clear(screen.getByLabelText('Slug (unique identifier)'));
    await user.type(screen.getByLabelText('Slug (unique identifier)'), 'sap-isu-qa');
    await user.type(screen.getByLabelText('Secret Reference Key *'), 'sap_qa_oauth');
    await user.click(screen.getByRole('button', { name: 'Save & Continue' }));

    await waitFor(() => {
      expect(onNavigate).toHaveBeenCalledWith(
        expect.objectContaining({ to: '/connections/$connectionId' }),
      );
    });
  });

  it('discovers entities, adds them, and triggers Sync Now on ConnectionDetailPage', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <ConnectionDetailPage connectionId="ig_con_local_sap_isu" onNavigate={onNavigate} />,
      { repository: repo },
    );

    expect(await screen.findByText('SAP IS-U Local Simulator')).toBeInTheDocument();
    expect(screen.getByText('MeterAssets')).toBeInTheDocument();

    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: 'Discover Entities' }));
    expect(await screen.findByText('ServiceOrders')).toBeInTheDocument();
    expect(screen.getByText('WorkOrders')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Add Selected/ }));
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });

    const syncButtons = await screen.findAllByRole('button', { name: 'Sync Now' });
    await user.click(syncButtons[0]!);
    await waitFor(() => {
      expect(screen.getByRole('tab', { name: /Sync Runs \(2\)/ })).toBeInTheDocument();
    });
  });
});
