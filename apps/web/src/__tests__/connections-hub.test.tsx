import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { ConnectionsHealthPage, CreateConnectionPage } from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Connections Hub & Create Connection', () => {
  it('renders Catalog first and switches to Active Connections second', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<ConnectionsHealthPage onNavigate={onNavigate} />);

    expect(await screen.findByText('SAP IS-U / S/4HANA Utilities ERP')).toBeInTheDocument();
    expect(screen.getByText('Oracle Utilities Meter Data Management')).toBeInTheDocument();

    const user = userEvent.setup();
    const connectButtons = screen.getAllByRole('button', { name: /Connect|Add Another/ });
    expect(connectButtons.length).toBeGreaterThanOrEqual(2);
    await user.click(connectButtons[0]!);
    expect(onNavigate).toHaveBeenCalledWith({ to: '/connections/new', vendor: 'landis_gyr' });

    await user.click(screen.getByRole('tab', { name: /Active Connections/ }));
    expect(onNavigate).toHaveBeenCalledWith({ to: '/connections', tab: 'active' });
    expect(await screen.findByText('SAP IS-U Local Simulator')).toBeInTheDocument();
    expect(screen.getByText('Landis+Gyr Command Center (North)')).toBeInTheDocument();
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
    await user.clear(screen.getByLabelText('Slug'));
    await user.type(screen.getByLabelText('Slug'), 'sap-isu-qa');
    await user.type(screen.getByLabelText('Secret Reference Key'), 'sap_qa_oauth');
    await user.click(screen.getByRole('button', { name: 'Save & Continue' }));

    await waitFor(() => {
      expect(onNavigate).toHaveBeenCalledWith(
        expect.objectContaining({ to: '/connections/$connectionId' }),
      );
    });
  });
});
