import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { KnownDataEntityKey, PlatformCapability } from '../domain';
import { WorkflowDetailPage } from '../presentation/pages';
import { renderWithCockpit } from '../testing';

describe('WorkflowDetailPage 3-Stage Pipeline Inspector', () => {
  it('switches WorkflowDetailPage between 3-stage Pipeline stepper and clickable Records tab', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <WorkflowDetailPage workflowId="outage-esc:FDR-NORTH-12" onNavigate={onNavigate} />,
      {
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    await waitFor(() => {
      expect(screen.getByText(/Execution Timeline/i)).toBeInTheDocument();
    });

    await user.click(screen.getByRole('tab', { name: /1\. Inbound/i }));
    expect(await screen.findByText('Inbound Event Overview')).toBeInTheDocument();
    expect(screen.getByText('Inbound Payloads (What We Received & Response)')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /3\. Outbound/i }));
    expect(await screen.findByText('Outbound Delivery Overview')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /Records \(1\)/i }));
    expect(await screen.findByText('MTR-LG-100001')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Inspect/i }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/explorer/$entityKey/$recordId',
      entityKey: KnownDataEntityKey.METER_EVENTS,
      recordId: 'ig_mev_001',
    });
  });
});
