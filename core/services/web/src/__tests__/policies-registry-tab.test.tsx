import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { PlatformCapability } from '../domain';
import { WorkflowsPage } from '../presentation/pages';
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
      session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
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
