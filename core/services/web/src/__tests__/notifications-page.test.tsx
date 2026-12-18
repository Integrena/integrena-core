import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { KnownDataEntityKey, PlatformCapability } from '../domain';
import { CockpitShell } from '../presentation/layout/CockpitShell';
import { NotificationsPage } from '../presentation/pages';
import { renderWithCockpit } from '../testing';

describe('CockpitShell Notifications Badge', () => {
  it('renders grouped sidebar navigation with unread bell badge', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <CockpitShell activePath="/batches" onNavigate={onNavigate}>
        <div>Batches Body</div>
      </CockpitShell>,
      {
        session: {
          capabilities: new Set([
            PlatformCapability.OPS_VIEWER,
            PlatformCapability.OPS_OPERATOR,
            PlatformCapability.OPS_REPLAY_ADMIN,
            PlatformCapability.SECURITY_AUDITOR,
          ]),
        },
      },
    );

    expect(screen.getByText('Dashboard')).toBeInTheDocument();
    expect(screen.getByText('Notifications')).toBeInTheDocument();
    expect(screen.getByText('Connections')).toBeInTheDocument();
    expect(screen.getByText('Workflows')).toBeInTheDocument();
    expect(screen.getByText('Data')).toBeInTheDocument();
    expect(screen.getByText('Deliveries')).toBeInTheDocument();
    expect(screen.queryByText('Outages')).not.toBeInTheDocument();
    expect(
      screen.queryByRole('navigation', { name: 'Data workspace sections' }),
    ).not.toBeInTheDocument();

    await waitFor(() => {
      expect(
        screen.getByRole('button', { name: /Notifications \(1 unread\)/i }),
      ).toBeInTheDocument();
    });
  });
});

describe('NotificationsPage', () => {
  it('navigates to deep link with query params from inbox alerts', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(<NotificationsPage onNavigate={onNavigate} />, {
      session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
    });

    await waitFor(() => {
      expect(
        screen.getByText('Feeder FDR-NORTH-12 Outage Escalated to OMS'),
      ).toBeInTheDocument();
    });
    expect(screen.getByText('+42 coalesced during cooldown')).toBeInTheDocument();

    const inspectButtons = screen.getAllByRole('button', { name: /Inspect/i });
    await user.click(inspectButtons[0]!);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/explorer',
      entityKey: KnownDataEntityKey.METER_EVENTS,
      q: 'FDR-NORTH-12',
    });
  });

  it('opens Delete Alert Rule confirmation modal', async () => {
    const user = userEvent.setup();
    renderWithCockpit(<NotificationsPage onNavigate={vi.fn()} />, {
      session: {
        capabilities: new Set([
          PlatformCapability.OPS_VIEWER,
          PlatformCapability.OPS_OPERATOR,
          PlatformCapability.OPS_REPLAY_ADMIN,
        ]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Alert Rules/i }));
    await waitFor(() => {
      expect(screen.getByText('Outage Escalations (In-App)')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Delete rule Outage Escalations/i }));
    expect(screen.getByText('Delete Alert Rule')).toBeInTheDocument();
  });

  it('opens Add Alert Rule dialog with accessible channel selector', async () => {
    const user = userEvent.setup();
    renderWithCockpit(<NotificationsPage onNavigate={vi.fn()} />, {
      session: {
        capabilities: new Set([
          PlatformCapability.OPS_VIEWER,
          PlatformCapability.OPS_REPLAY_ADMIN,
        ]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Alert Rules/i }));
    await user.click(screen.getByRole('button', { name: /Add Alert Rule/i }));

    expect(screen.getByLabelText('Rule Name')).toBeInTheDocument();
    expect(screen.getByLabelText('Alert rule channel')).toBeInTheDocument();
    expect(screen.getByLabelText('Alert rule minimum severity')).toBeInTheDocument();
  });
});
