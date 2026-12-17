import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { KnownDataEntityKey, PlatformCapability } from '../domain';
import { CockpitShell } from '../presentation/layout/CockpitShell';
import { NotificationsPage, WorkflowDetailPage, WorkflowsPage } from '../presentation/pages';
import { parseCockpitDeepLink } from '../presentation/shared';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('parseCockpitDeepLink', () => {
  it('parses internal deep links with query parameters', () => {
    expect(parseCockpitDeepLink('/explorer?entityKey=meter_events&q=FDR-NORTH-12')).toEqual({
      to: '/explorer',
      entityKey: KnownDataEntityKey.METER_EVENTS,
      q: 'FDR-NORTH-12',
    });
    expect(parseCockpitDeepLink('/quarantine?batchId=ig_bat_001')).toEqual({
      to: '/quarantine',
      batchId: 'ig_bat_001',
    });
    expect(parseCockpitDeepLink('/explorer?entityKey=meter_assets&q=MTR-1')).toEqual({
      to: '/explorer',
      entityKey: KnownDataEntityKey.METER_ASSETS,
      q: 'MTR-1',
    });
    expect(parseCockpitDeepLink('/explorer/meter_assets/MTR-99')).toEqual({
      to: '/explorer/$entityKey/$recordId',
      entityKey: KnownDataEntityKey.METER_ASSETS,
      recordId: 'MTR-99',
    });
    expect(parseCockpitDeepLink('/workflows/sync%2Fsap%2F001')).toEqual({
      to: '/workflows/$workflowId',
      workflowId: 'sync/sap/001',
    });
  });

  it('rejects external origins and malformed percent-encoding without throwing', () => {
    expect(parseCockpitDeepLink('https://evil.example/outages')).toBeNull();
    expect(parseCockpitDeepLink('//evil.example/outages')).toBeNull();
    expect(parseCockpitDeepLink('/workflows/100%/run')).toBeNull();
    expect(parseCockpitDeepLink('/connections/%E0%A4%A')).toBeNull();
  });
});

describe('CockpitShell', () => {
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

describe('WorkflowsPage', () => {
  it('renders human-readable workflow runs, category pills, and catalog tab', async () => {
    const user = userEvent.setup();
    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      session: {
        capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
      },
    });

    await waitFor(() => {
      expect(screen.getByText('SAP IS-U → Meter Assets')).toBeInTheDocument();
    });
    expect(screen.getByText('Outage Escalation Sweep')).toBeInTheDocument();
    expect(screen.getByText('Feeder FDR-NORTH-12')).toBeInTheDocument();
    expect(screen.getByLabelText('Filter by workflow')).toBeInTheDocument();
    expect(screen.getByLabelText('Filter workflows by status')).toBeInTheDocument();
    expect(screen.getByLabelText('Filter workflows by queue')).toBeInTheDocument();

    // Filter to Business Workflows category pill
    await user.click(screen.getByRole('button', { name: 'Business Workflows' }));
    await waitFor(() => {
      expect(screen.queryByText('SAP IS-U → Meter Assets')).not.toBeInTheDocument();
    });
    expect(screen.getByText('Outage Escalation Sweep')).toBeInTheDocument();

    // Switch to Workflow Catalog tab
    await user.click(screen.getByRole('tab', { name: /Workflow Catalog/i }));
    expect(await screen.findByText('Real-Time Outage Processing')).toBeInTheDocument();
  });

  it('gates schedule Trigger Now behind a confirmation dialog', async () => {
    const user = userEvent.setup();
    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      session: {
        capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Schedules/i }));
    await waitFor(() => {
      expect(screen.getByText('SAP IS-U → Meter Assets')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Trigger Now/i }));
    expect(screen.getByText('Trigger Schedule Immediately')).toBeInTheDocument();
  });

  it('surfaces ApiProblemBanner when backend returns 503', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    vi.spyOn(repo, 'listWorkflows').mockResolvedValueOnce({
      ok: false,
      error: {
        status: 503,
        code: 'SERVER_ERROR',
        serverCode: 'TEMPORAL_UNAVAILABLE',
        message: 'Temporal Server unreachable.',
      },
    });
    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      repository: repo,
      session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
    });

    await waitFor(() => {
      expect(screen.getByText(/Temporal Server unreachable/i)).toBeInTheDocument();
    });
  });
});

describe('WorkflowDetailPage', () => {
  it('renders timeline steps while hiding Force Terminate for non-admin operators', async () => {
    renderWithCockpit(
      <WorkflowDetailPage workflowId="outage-esc:FDR-NORTH-12" onNavigate={vi.fn()} />,
      {
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
        },
      },
    );

    await waitFor(() => {
      expect(screen.getByText(/Execution Timeline/i)).toBeInTheDocument();
    });
    expect(screen.getByText('energy.execute_connection_entity_sync')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Records \(1\)/i })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /Cancel Run/i })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Force Terminate/i })).not.toBeInTheDocument();
  });

  it('renders invalid identifier alert when workflowId is whitespace', () => {
    renderWithCockpit(<WorkflowDetailPage workflowId="   " onNavigate={vi.fn()} />, {
      session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
    });
    expect(screen.getByText('Invalid Workflow Identifier')).toBeInTheDocument();
  });
});

describe('NotificationsPage', () => {
  it('navigates to deep link with query params from inbox alerts', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(<NotificationsPage onNavigate={onNavigate} />, {
      session: {
        capabilities: new Set([PlatformCapability.OPS_VIEWER]),
      },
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

    await user.click(
      screen.getByRole('button', { name: /Delete rule Outage Escalations/i }),
    );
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
