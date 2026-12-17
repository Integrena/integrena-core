import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { CockpitAuthRoot } from '../app/OidcAuthBridge';
import { OpsCockpitProvider, useOperatorSession } from '../application';
import {
  expandUtilityClaimsToCapabilities,
  KnownDataEntityKey,
  ReplayStage,
  ReplayTargetType,
} from '../domain';
import { CockpitShell } from '../presentation/layout/CockpitShell';
import {
  RawSnippetSheet,
  ReplaySheet,
  VisualPipelineCard,
} from '../presentation/shared';
import { renderWithCockpit, SEED_RAW_SNIPPET } from '../testing';

function SessionProbe(): React.JSX.Element {
  const session = useOperatorSession();
  return (
    <div>
      <span data-testid="auth-state">{String(session.isAuthenticated)}</span>
      <span data-testid="cap-count">{session.capabilities.size}</span>
    </div>
  );
}

describe('Phase 4B Security, Race & Workbench Hardening', () => {
  it('fails closed in production when OIDC env configuration is missing', () => {
    const queryClient = new QueryClient();
    render(
      <QueryClientProvider client={queryClient}>
        <CockpitAuthRoot isProdOverride oidcConfigOverride={null}>
          <div>Protected Cockpit</div>
        </CockpitAuthRoot>
      </QueryClientProvider>,
    );

    expect(screen.getByText('OIDC Authentication Required (Fail-Closed)')).toBeInTheDocument();
    expect(screen.queryByText('Protected Cockpit')).not.toBeInTheDocument();
  });

  it('defaults OpsCockpitProvider to unauthenticated with zero capabilities (fail-closed)', () => {
    const queryClient = new QueryClient();
    render(
      <QueryClientProvider client={queryClient}>
        <OpsCockpitProvider>
          <SessionProbe />
        </OpsCockpitProvider>
      </QueryClientProvider>,
    );

    expect(screen.getByTestId('auth-state')).toHaveTextContent('false');
    expect(screen.getByTestId('cap-count')).toHaveTextContent('0');
  });

  it('ignores Object.prototype keys in expandUtilityClaimsToCapabilities without crashing', () => {
    const caps = expandUtilityClaimsToCapabilities(['toString', 'constructor', 'valueOf']);
    expect(caps.size).toBe(0);
  });

  it('renders RawSnippetSheet with custom non-standard byte length and steps offsets', async () => {
    renderWithCockpit(
      <RawSnippetSheet
        target={{ batchId: 'ig_bat_01J9AMI0001', offset: 0, length: 256, totalBytes: 1024 }}
        onClose={vi.fn()}
      />,
    );

    expect(await screen.findByText(/IntervalReading meter="M-100"/)).toBeInTheDocument();
    expect(screen.getByLabelText('Snippet window size')).toHaveTextContent('256 B');

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: 'Next' }));
    await waitFor(() => {
      expect(
        screen.getByText(new RegExp(`offset ${SEED_RAW_SNIPPET.contentUtf8.length}`)),
      ).toBeInTheDocument();
    });
  });

  it('renders branching VisualPipelineCard DAG and drills into target screen on stage click', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <VisualPipelineCard
        pipeline={{
          pipelineId: 'ami_fanout',
          name: 'AMI Fan-Out Pipeline',
          stages: [
            { stageId: 'hes_pull', label: 'HES Pull', kind: 'INGEST', processed24h: 100, failed24h: 0, lagCount: 0 },
            { stageId: 'silver_out', label: 'MDM Egress', kind: 'DELIVER', processed24h: 98, failed24h: 0, lagCount: 0 },
            { stageId: 'quarantine_out', label: 'Quarantine Sink', kind: 'NORMALIZE', processed24h: 2, failed24h: 1, lagCount: 0 },
          ],
          edges: [
            { sourceStageId: 'hes_pull', targetStageId: 'silver_out' },
            { sourceStageId: 'hes_pull', targetStageId: 'quarantine_out' },
          ],
        }}
        onNavigate={onNavigate}
      />,
    );

    expect(screen.getByText('→ MDM Egress · Quarantine Sink')).toBeInTheDocument();
    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: /^Quarantine Sink/ }));
    expect(onNavigate).toHaveBeenCalledWith({ to: '/quarantine' });
  });

  it('routes outage_feeder_escalation stages (last_gasp, feeder_group, oms_publish) to Meter Events and Deliveries', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <VisualPipelineCard
        pipeline={{
          pipelineId: 'outage_feeder_escalation',
          name: 'Outage Feeder Escalation',
          stages: [
            {
              stageId: 'last_gasp',
              label: 'HES Last-Gasp Events',
              kind: 'INGEST',
              processed24h: 42,
              failed24h: 0,
              lagCount: 0,
            },
            {
              stageId: 'feeder_group',
              label: 'Feeder / Transformer Lease',
              kind: 'WORKFLOW',
              processed24h: 0,
              failed24h: 0,
              lagCount: 3,
            },
            {
              stageId: 'oms_publish',
              label: 'OMS Outage Publication',
              kind: 'EGRESS',
              processed24h: 12,
              failed24h: 0,
              lagCount: 0,
            },
          ],
          edges: [
            { sourceStageId: 'last_gasp', targetStageId: 'feeder_group' },
            { sourceStageId: 'feeder_group', targetStageId: 'oms_publish' },
          ],
        }}
        onNavigate={onNavigate}
      />,
    );

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: /^HES Last-Gasp Events/ }));
    expect(onNavigate).toHaveBeenLastCalledWith({
      to: '/explorer',
      entityKey: KnownDataEntityKey.METER_EVENTS,
    });

    await user.click(screen.getByRole('button', { name: /^Feeder \/ Transformer Lease/ }));
    expect(onNavigate).toHaveBeenLastCalledWith({
      to: '/explorer',
      entityKey: KnownDataEntityKey.METER_EVENTS,
    });

    await user.click(screen.getByRole('button', { name: /^OMS Outage Publication/ }));
    expect(onNavigate).toHaveBeenLastCalledWith({ to: '/deliveries' });
  });

  it('invalidates ReplaySheet preview when payload override is edited and rejects invalid JSON', async () => {
    renderWithCockpit(
      <ReplaySheet
        seed={{
          targetId: 'ig_bat_01J9AMI0001',
          targetType: ReplayTargetType.BATCH,
          targetStage: ReplayStage.STAGE_1_BRONZE_RAW,
        }}
        onClose={vi.fn()}
      />,
    );

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: 'Preview Impact' }));
    expect(await screen.findByText('Dry-Run Impact Summary')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Replay' })).toBeEnabled();

    // Expanding Modify & Replay and editing payload must immediately invalidate the prior preview
    await user.click(screen.getByLabelText('Edit Payload Before Replay'));
    const payloadInput = screen.getByLabelText('JSON Payload Override');
    await user.type(payloadInput, 'not-valid-json');
    expect(screen.getByRole('button', { name: 'Replay' })).toBeDisabled();

    await user.click(screen.getByRole('button', { name: 'Preview Impact' }));
    expect(await screen.findByText('Invalid JSON syntax in payload override.')).toBeInTheDocument();
  });

  it('renders CockpitShell mobile navigation drawer with distinct nav landmark', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <CockpitShell activePath="/extractions/ig_job_1" onNavigate={onNavigate}>
        <div>Content</div>
      </CockpitShell>,
    );

    const menuButton = screen.getByRole('button', { name: 'Open navigation menu' });
    expect(menuButton).toHaveAttribute('aria-expanded', 'false');
    const user = userEvent.setup({ delay: null });
    await user.click(menuButton);
    expect(
      await screen.findByRole('navigation', { name: 'Mobile Energy Operations Navigation' }),
    ).toBeInTheDocument();
  });
});
