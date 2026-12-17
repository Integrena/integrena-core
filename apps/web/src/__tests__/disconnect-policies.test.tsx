import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { KnownDataEntityKey, PlatformCapability, WebhookVerificationStrategy } from '../domain';
import { CreateWebhookEndpointDialog } from '../presentation/components/connections/CreateWebhookEndpointDialog';
import {
  ConnectionDetailPage,
  DataExplorerPage,
  WorkflowsPage,
} from '../presentation/pages';
import { parseCockpitDeepLink } from '../presentation/shared';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Workflows Generic Policies Registry Tab', () => {
  it('creates a named policy with schema-driven fields', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      repository: repo,
      session: {
        capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Policies/i }));

    await waitFor(() => {
      expect(screen.getByText('Residential Credit Disconnect')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Create Policy/i }));

    await user.type(screen.getByLabelText('Policy Name'), 'Commercial Credit Disconnect');
    expect(screen.getByLabelText('Policy Key (Immutable Slug)')).toHaveValue(
      'commercial_credit_disconnect',
    );

    const ttlInput = screen.getByLabelText('Default Command TTL (Minutes)');
    await user.clear(ttlInput);
    await user.type(ttlInput, '120');

    await user.click(screen.getByRole('button', { name: /Add Interval/i }));
    await user.click(screen.getByRole('button', { name: /^Create Policy$/i }));

    await waitFor(() => {
      expect(screen.getByText('Commercial Credit Disconnect')).toBeInTheDocument();
    });

    const all = await repo.listPolicies();
    expect(all.ok).toBe(true);
    if (all.ok) {
      expect(all.value.length).toBe(2);
      const created = all.value.find((p) => p.policyKey === 'commercial_credit_disconnect');
      expect(created?.configJson.default_command_ttl_minutes).toBe(120);
    }
  });

  it('allows clearing optional friday_cutoff_local field to null', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      repository: repo,
      session: {
        capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Policies/i }));
    await waitFor(() => {
      expect(screen.getByText('Residential Credit Disconnect')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Edit Residential Credit Disconnect/i }));

    const fridayInput = screen.getByLabelText('Friday Cutoff (Optional HH:MM)');
    expect(fridayInput).toHaveValue('13:00');
    await user.clear(fridayInput);
    expect(fridayInput).toHaveValue('');

    await user.click(screen.getByRole('button', { name: /Save Policy/i }));

    await waitFor(() => {
      expect(screen.getByText('v2')).toBeInTheDocument();
    });

    const all = await repo.listPolicies();
    expect(all.ok).toBe(true);
    if (all.ok) {
      expect(all.value[0]?.configJson.friday_cutoff_local).toBeNull();
    }
  });

  it('bumps policy version on update', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      repository: repo,
      session: {
        capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Policies/i }));
    await waitFor(() => {
      expect(screen.getByText('Residential Credit Disconnect')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Edit Residential Credit Disconnect/i }));

    const nameInput = screen.getByLabelText('Policy Name');
    await user.clear(nameInput);
    await user.type(nameInput, 'Residential Credit Disconnect Updated');

    await user.click(screen.getByRole('button', { name: /Save Policy/i }));

    await waitFor(() => {
      expect(screen.getByText('Residential Credit Disconnect Updated')).toBeInTheDocument();
      expect(screen.getByText('v2')).toBeInTheDocument();
    });
  });

  it('requires audited confirmation dialog before deleting a calendar event', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      repository: repo,
      session: {
        capabilities: new Set([
          PlatformCapability.OPS_VIEWER,
          PlatformCapability.OPS_OPERATOR,
          PlatformCapability.OPS_REPLAY_ADMIN,
        ]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Policies/i }));

    await waitFor(() => {
      expect(screen.getByText('Independence Day')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Add Calendar Event/i }));
    await user.type(screen.getByLabelText('Event Name'), 'Diwali Festival');
    await user.click(screen.getByRole('button', { name: /^Add Event$/i }));

    await waitFor(() => {
      expect(screen.getByText('Diwali Festival')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Remove Diwali Festival/i }));
    await user.type(
      screen.getByLabelText(/Audit Reason \/ Incident Ticket/i),
      'CHG-4410: Updated regional holiday schedule',
    );
    await user.click(screen.getByRole('button', { name: /Confirm Remove/i }));

    await waitFor(() => {
      expect(screen.queryByText('Diwali Festival')).not.toBeInTheDocument();
    });
  });

  it('renders read-only view title for OPS_VIEWER without mutation controls', async () => {
    const user = userEvent.setup();
    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      session: {
        capabilities: new Set([PlatformCapability.OPS_VIEWER]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Policies/i }));

    await waitFor(() => {
      expect(screen.getByText('Residential Credit Disconnect')).toBeInTheDocument();
    });

    expect(screen.queryByRole('button', { name: /Create Policy/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Add Calendar Event/i })).not.toBeInTheDocument();

    await user.click(screen.getByText('Residential Credit Disconnect'));
    await waitFor(() => {
      expect(screen.getByText('View Policy: Residential Credit Disconnect')).toBeInTheDocument();
    });
  });

  it('deletes a workflow policy after audited confirmation', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      repository: repo,
      session: {
        capabilities: new Set([
          PlatformCapability.OPS_VIEWER,
          PlatformCapability.OPS_OPERATOR,
          PlatformCapability.OPS_REPLAY_ADMIN,
        ]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Policies/i }));
    await waitFor(() => {
      expect(screen.getByText('Residential Credit Disconnect')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Delete Residential Credit Disconnect/i }));
    await user.type(
      screen.getByLabelText(/Audit Reason \/ Incident Ticket/i),
      'CHG-9012: Retire legacy disconnect policy',
    );
    await user.click(screen.getByRole('button', { name: /Confirm Delete/i }));

    await waitFor(() => {
      expect(screen.queryByText('Residential Credit Disconnect')).not.toBeInTheDocument();
    });
  });
});

describe('Connection Detail Inbound Routes Tab', () => {
  it('rotates webhook secret for bound endpoint', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(
      <ConnectionDetailPage
        connectionId="conn_oracle_mdm"
        initialTab="inbound-routes"
        onNavigate={vi.fn()}
      />,
      {
        repository: repo,
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
        },
      },
    );

    await waitFor(() => {
      expect(screen.getByText('Oracle MDM Inbound Gateway')).toBeInTheDocument();
    });

    expect(screen.getByText(/\/api\/v1\/ingress\/oracle-mdm/)).toBeInTheDocument();
    expect(screen.getByText('mdm.remote_disconnect.requested')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Rotate Secret/i }));
    await user.type(screen.getByLabelText('New Primary Secret Ref'), 'secret/oracle-mdm-hmac-v2');
    await user.click(screen.getByRole('button', { name: /^Rotate Secret$/i }));

    await waitFor(() => {
      expect(screen.getByText('secret/oracle-mdm-hmac-v2')).toBeInTheDocument();
    });
  });

  it('adds a COMMAND event route with aligned dispatch mode', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(
      <ConnectionDetailPage
        connectionId="conn_oracle_mdm"
        initialTab="inbound-routes"
        onNavigate={vi.fn()}
      />,
      {
        repository: repo,
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
        },
      },
    );

    await waitFor(() => {
      expect(screen.getByText('Oracle MDM Inbound Gateway')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Add Event Route/i }));
    const patternInput = screen.getByLabelText('Event Pattern');
    await user.clear(patternInput);
    await user.type(patternInput, 'hes.command.completed');
    await user.click(screen.getByRole('button', { name: /^Add Route$/i }));

    await waitFor(() => {
      expect(screen.getByText('hes.command.completed')).toBeInTheDocument();
    });
  });

  it('parses inbound-routes tab deep links safely', () => {
    expect(parseCockpitDeepLink('/connections/conn_oracle_mdm?tab=inbound-routes')).toEqual({
      to: '/connections/$connectionId',
      connectionId: 'conn_oracle_mdm',
      tab: 'inbound-routes',
    });
  });

  it('shows Active status badge to OPS_VIEWER without mutation controls', async () => {
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(
      <ConnectionDetailPage
        connectionId="conn_oracle_mdm"
        initialTab="inbound-routes"
        onNavigate={vi.fn()}
      />,
      {
        repository: repo,
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER]),
        },
      },
    );

    await waitFor(() => {
      expect(screen.getByText('Oracle MDM Inbound Gateway')).toBeInTheDocument();
    });

    expect(screen.getByText('Active')).toBeInTheDocument();
    expect(screen.queryByRole('switch')).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Rotate Secret/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Add Event Route/i })).not.toBeInTheDocument();
  });

  it('toggles inbound webhook endpoint active state to Paused', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(
      <ConnectionDetailPage
        connectionId="conn_oracle_mdm"
        initialTab="inbound-routes"
        onNavigate={vi.fn()}
      />,
      {
        repository: repo,
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
        },
      },
    );

    await waitFor(() => {
      expect(screen.getByText('Oracle MDM Inbound Gateway')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('switch', { name: /Toggle Oracle MDM Inbound Gateway active/i }));

    await waitFor(() => {
      expect(screen.getByText('Paused')).toBeInTheDocument();
    });
  });

  it('submits MUTUAL_TLS webhook endpoint creation with client subject DN', async () => {
    const user = userEvent.setup();
    const onSubmit = vi.fn().mockResolvedValue(true);
    const onOpenChange = vi.fn();

    renderWithCockpit(
      <CreateWebhookEndpointDialog
        open
        onOpenChange={onOpenChange}
        connectionId="conn_oracle_mdm"
        defaultSlug="oracle-mdm-mtls"
        defaultName="Oracle MDM mTLS"
        isPending={false}
        onSubmit={onSubmit}
      />,
    );

    const strategyTrigger = screen.getByRole('combobox', { name: /Verification Strategy/i });
    strategyTrigger.focus();
    await user.keyboard('{Enter}');
    await user.click(await screen.findByRole('option', { name: /Mutual TLS/i }));
    await user.type(screen.getByLabelText('Allowed mTLS Client Subject'), 'CN=mdm.utility.internal');
    await user.click(screen.getByRole('button', { name: /Create Endpoint/i }));

    await waitFor(() => {
      expect(onSubmit).toHaveBeenCalledWith({
        endpointSlug: 'oracle-mdm-mtls',
        name: 'Oracle MDM mTLS',
        verificationStrategy: WebhookVerificationStrategy.MUTUAL_TLS,
        primarySecretRef: null,
        allowedMtlsSubject: 'CN=mdm.utility.internal',
        boundConnectionId: 'conn_oracle_mdm',
      });
    });
  });
});

describe('Data Explorer Device Commands', () => {
  it('displays device_commands canonical records cleanly', async () => {
    renderWithCockpit(
      <DataExplorerPage
        initialEntityKey={KnownDataEntityKey.DEVICE_COMMANDS}
        onNavigate={vi.fn()}
      />,
    );

    await waitFor(() => {
      expect(screen.getByText('MDM-DISC-001')).toBeInTheDocument();
    });
    expect(screen.getByText('HES_DISCONNECTED')).toBeInTheDocument();
  });
});
