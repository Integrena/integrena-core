import { ApiErrorCode } from '@integrena/ui/network';
import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { KnownDataEntityKey, PlatformCapability } from '../domain';
import {
  AuditLogPage,
  buildQuarantineCsv,
  ConnectionsHealthPage,
  DataExplorerPage,
  DeliveriesPage,
  ExtractionDetailPage,
  ExtractionsPage,
  HealthOverviewPage,
  LineageSearchPage,
  QuarantineWorkbenchPage,
} from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Energy Operations Cockpit read screens', () => {
  it('renders HealthOverviewPage KPIs linking lineage search', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<HealthOverviewPage onNavigate={onNavigate} />);

    expect(await screen.findByText('99.42%')).toBeInTheDocument();
    expect(screen.getByText('ZERO-LOSS BALANCED')).toBeInTheDocument();
    expect(screen.getByText('Recent Activity')).toBeInTheDocument();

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

    expect(await screen.findByText('LIVE')).toBeInTheDocument();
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

  it('renders Meter Events inside DataExplorerPage and opens RecordDetailPage on row click', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <DataExplorerPage initialEntityKey={KnownDataEntityKey.METER_EVENTS} onNavigate={onNavigate} />,
    );

    expect(await screen.findByText('HES_LANDIS_GYR-T00001-00001')).toBeInTheDocument();
    const user = userEvent.setup();
    await user.click(screen.getByText('HES_LANDIS_GYR-T00001-00001'));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/explorer/$entityKey/$recordId',
      entityKey: KnownDataEntityKey.METER_EVENTS,
      recordId: 'ig_mev_01J9MEV0001',
    });
  });

  it('renders ConnectionsHealthPage Active Connections tab with clean connection cards', async () => {
    renderWithCockpit(<ConnectionsHealthPage initialTab="active" />);

    expect(await screen.findByText('Landis+Gyr Command Center (North)')).toBeInTheDocument();
    expect(screen.getAllByRole('button', { name: 'Manage Entities' }).length).toBeGreaterThanOrEqual(1);
  });

  it('blocks AuditLogPage when operator lacks security:auditor capability', async () => {
    renderWithCockpit(<AuditLogPage />, {
      session: {
        capabilities: new Set([PlatformCapability.OPS_VIEWER]),
      },
    });

    expect(screen.getByText('Access Restricted by Utility Cell Policy')).toBeInTheDocument();
    expect(screen.getByText(PlatformCapability.SECURITY_AUDITOR)).toBeInTheDocument();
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
