import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { KnownDataEntityKey } from '../domain';
import { DataExplorerPage } from '../presentation/pages/DataExplorerPage';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('DataExplorerPage entity switching isolation', () => {
  it('clears previous entity rows and loads the newly selected entity cleanly', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const user = userEvent.setup();

    renderWithCockpit(
      <DataExplorerPage
        initialEntityKey={KnownDataEntityKey.METER_ASSETS}
        onNavigate={vi.fn()}
      />,
      { repository: repo },
    );

    expect(await screen.findByText('M-100')).toBeInTheDocument();

    const selector = screen.getByRole('combobox', { name: 'Select data entity' });
    await user.click(selector);
    const consumersOption = await screen.findByText('Consumers');
    await user.click(consumersOption);

    expect(await screen.findByText('ACC-1001')).toBeInTheDocument();
    expect(screen.queryByText('M-100')).not.toBeInTheDocument();
  });
});
