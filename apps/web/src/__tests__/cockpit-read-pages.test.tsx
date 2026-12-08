import { ApiErrorCode } from '@integrena/ui/network';
import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { UtilityCapability } from '../domain';
import {
  AuditLogPage,
  buildQuarantineCsv,
  ConnectionsHealthPage,
  DeliveriesPage,
  ExtractionDetailPage,
  ExtractionsPage,
  HealthOverviewPage,
  LineageSearchPage,
  OutagesPage,
  QuarantineWorkbenchPage,
} from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Energy Operations Cockpit read screens', () => {
  it('renders HealthOverviewPage KPIs, zero-loss accounting, and visual pipelines', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<HealthOverviewPage onNavigate={onNavigate} />);

    expect(await screen.findByText('99.42%')).toBeInTheDocument();
    expect(screen.getByText('ZERO-LOSS BALANCED')).toBeInTheDocument();
    expect(screen.getByText('AMI Interval Ingestion & Pre-VEE')).toBeInTheDocument();

    const user = userEvent.setup();
    await user.type(screen.getByLabelText('Global lineage search'), 'M-100');
    await user.click(screen.getByRole('button', { name: 'Trace Lineage' }));
    expect(onNavigate).toHaveBeenCalledWith({ to: '/lineage', q: 'M-100' });
  });

  it('renders ExtractionsPage and navigates into job details', async () => {
    const onOpenJob = vi.fn();
    renderWithCockpit(<ExtractionsPage onOpenJob={onOpenJob} />);

    expect(await screen.findByText('oracle_mdm')).toBeInTheDocument();
    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: 'Inspect' }));
    expect(onOpenJob).toHaveBeenCalledWith('ig_job_01J9EXT0001');
  });

  it('renders ExtractionDetailPage with live Temporal progress and slices', async () => {
    renderWithCockpit(<ExtractionDetailPage jobId="ig_job_01J9EXT0001" onBack={vi.fn()} />);

    expect(await screen.findByText('LIVE @workflow.query')).toBeInTheDocument();
    expect(screen.getByText('HES_TIMEOUT')).toBeInTheDocument();
    const replayButtons = screen.getAllByRole('button', { name: 'Replay Slice' });
    // First slice is DELIVERED (disabled); second slice is TIMED_OUT (enabled)
    expect(replayButtons[0]).toBeDisabled();
    expect(replayButtons[1]).toBeEnabled();
  });

  it('renders LineageSearchPage diagnosis card, waterfall, and Bronze raw snippet drawer', async () => {
    renderWithCockpit(<LineageSearchPage initialQuery="M-100" onOpenJob={vi.fn()} />);

    expect(
      await screen.findByText('Outbound delivery to oracle_mdm failed (HTTP 503)'),
    ).toBeInTheDocument();
    expect(screen.getByText('FDR-7')).toBeInTheDocument();
    expect(screen.getByText('MDM_UPSTREAM_503')).toBeInTheDocument();

    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: 'Raw Snippet' }));
    expect(await screen.findByText(/IntervalReading meter="M-100"/)).toBeInTheDocument();
  });

  it('renders QuarantineWorkbenchPage with batches and Pre-VEE remediation hints', async () => {
    renderWithCockpit(<QuarantineWorkbenchPage />);

    expect(
      await screen.findByText(/Enroll meter M-100 in the utility MeterAsset registry/),
    ).toBeInTheDocument();
    expect(screen.getByText('UNKNOWN_METER_ASSET')).toBeInTheDocument();
    expect(screen.getByText('NEGATIVE_CONSUMPTION_VALUE')).toBeInTheDocument();
  });

  it('renders DeliveriesPage with external ACK and failed replay availability', async () => {
    renderWithCockpit(<DeliveriesPage />);

    expect(await screen.findByText('MDM_UPSTREAM_503')).toBeInTheDocument();
    const replayButtons = screen.getAllByRole('button', { name: 'Replay' });
    // First delivery is FAILED (enabled); second delivery is DELIVERED (disabled)
    expect(replayButtons[0]).toBeEnabled();
    expect(replayButtons[1]).toBeDisabled();
  });

  it('renders OutagesPage and supports one-click meter lineage trace', async () => {
    const onTraceMeter = vi.fn();
    renderWithCockpit(<OutagesPage onTraceMeter={onTraceMeter} />);

    expect(await screen.findByText('ESCALATED')).toBeInTheDocument();
    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: 'Trace' }));
    expect(onTraceMeter).toHaveBeenCalledWith('M-100');
  });

  it('renders ConnectionsHealthPage with mTLS cert countdown and circuit breaker state', async () => {
    renderWithCockpit(<ConnectionsHealthPage />);

    expect(await screen.findByText('Landis+Gyr Command Center (North)')).toBeInTheDocument();
    expect(screen.getByText('CRITICAL (5d)')).toBeInTheDocument();
    expect(screen.getByText('CB: OPEN')).toBeInTheDocument();
  });

  it('blocks AuditLogPage when operator lacks security:auditor capability', async () => {
    renderWithCockpit(<AuditLogPage />, {
      session: {
        capabilities: new Set([UtilityCapability.OPS_VIEWER]),
      },
    });

    expect(screen.getByText('Access Restricted by Utility Cell Policy')).toBeInTheDocument();
    expect(screen.getByText(UtilityCapability.SECURITY_AUDITOR)).toBeInTheDocument();
  });

  it('renders AuditLogPage records when security:auditor capability is granted', async () => {
    renderWithCockpit(<AuditLogPage />);

    expect(
      await screen.findByText('INC-48001: Replay MDM batch after scheduled upgrade'),
    ).toBeInTheDocument();
  });

  it('renders fail-closed ApiProblemBanner with remediation hint on 503 AUTHZ_UNAVAILABLE', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    repo.failNextWith = {
      code: ApiErrorCode.SERVER_ERROR,
      status: 503,
      serverCode: 'AUTHZ_UNAVAILABLE',
      message: 'Local PDP runtime unavailable.',
      remediationHint: 'Verify PostgreSQL connection pool and retry.',
    };

    renderWithCockpit(<ConnectionsHealthPage />, { repository: repo });

    await waitFor(() => {
      expect(
        screen.getByText(/Authorization Runtime Unavailable \(Fail-Closed\)/),
      ).toBeInTheDocument();
    });
    expect(screen.getByText(/Verify PostgreSQL connection pool/)).toBeInTheDocument();
  });

  it('escapes spreadsheet formulas cleanly in buildQuarantineCsv export', () => {
    const csv = buildQuarantineCsv([
      {
        meterSerial: '=CMD|calc',
        reasonCode: 'UNKNOWN_METER_ASSET',
        remediationHint: 'Enroll "meter"',
        intervalStartUtc: '2026-12-08T11:00:00Z',
        obisCode: '1-0:1.8.0',
        rawValue: '+12.4',
        detail: null,
        rawByteOffset: 128,
        rawByteLength: 256,
      },
    ]);
    expect(csv).toContain(`"'=CMD|calc"`);
    expect(csv).toContain(`"'+12.4"`);
    expect(csv).toContain(`"Enroll ""meter"""`);
  });
});
