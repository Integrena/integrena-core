import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  canOperateCockpit,
  KnownDataEntityKey,
  OperatorAuditAction,
  PlatformCapability,
} from '../domain';
import { BatchesPage, DataExplorerPage, RecordDetailPage } from '../presentation/pages';
import { renderWithCockpit } from '../testing';

describe('Canonical Data Explorer & Batches screens', () => {
  it('exposes backend-aligned OperatorAuditAction values including connection and PII audits', () => {
    expect(OperatorAuditAction.REPLAY_EXECUTE).toBe('REPLAY_EXECUTE');
    expect(OperatorAuditAction.CONNECTION_CREATE).toBe('CONNECTION_CREATE');
    expect(OperatorAuditAction.CONNECTION_SYNC_TRIGGER).toBe('CONNECTION_SYNC_TRIGGER');
    expect(OperatorAuditAction.CONNECTION_CHECKPOINT_RESET).toBe('CONNECTION_CHECKPOINT_RESET');
    expect(OperatorAuditAction.PII_RECORD_VIEW).toBe('PII_RECORD_VIEW');
  });

  it('grants cockpit operation capability when OPS_REPLAY_ADMIN is held directly', () => {
    expect(canOperateCockpit(new Set([PlatformCapability.OPS_REPLAY_ADMIN]))).toBe(true);
  });

  it('renders BatchesPage zero-loss breakdown to open Replay drawer', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<BatchesPage onNavigate={onNavigate} />);

    expect(await screen.findByText('AMI Batches')).toBeInTheDocument();
    expect(await screen.findByText(/500 raw/)).toBeInTheDocument();

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getAllByRole('button', { name: 'Replay' })[0]!);
    expect(await screen.findByText('Replay Pipeline Stage')).toBeInTheDocument();
  });

  it('deep-links from BatchesPage Normalized action into Interval Readings explorer', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<BatchesPage onNavigate={onNavigate} />);

    expect(await screen.findByText(/500 raw/)).toBeInTheDocument();
    const user = userEvent.setup({ delay: null });
    await user.click(screen.getAllByRole('button', { name: 'Normalized' })[0]!);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/explorer',
      entityKey: KnownDataEntityKey.INTERVAL_READINGS,
      batchId: 'ig_bat_01J9AMI0001',
    });
  });

  it('navigates from schema-driven DataExplorerPage meter row to record detail', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<DataExplorerPage onNavigate={onNavigate} />);

    expect(await screen.findByText('M-100')).toBeInTheDocument();
    expect(screen.getByText('Meter Serial')).toBeInTheDocument();
    expect(screen.getByText('Service Point')).toBeInTheDocument();

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByText('M-100'));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/explorer/$entityKey/$recordId',
      entityKey: KnownDataEntityKey.METER_ASSETS,
      recordId: 'ig_mtr_01J9MTR0001',
    });
  });

  it('expands orphan quality checks banner in DataExplorerPage to switch entities', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<DataExplorerPage onNavigate={onNavigate} />);

    expect(
      await screen.findByText(/cross-entity business-key references pending upstream sync/),
    ).toBeInTheDocument();

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: /View checks/i }));
    await user.click(
      await screen.findByText('Active Meter Assets without a Head-End System routing binding'),
    );
    expect(await screen.findByText('Meter Serial')).toBeInTheDocument();
  });

  it('displays server-masked PII indicators when inspecting Consumers in DataExplorerPage', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <DataExplorerPage initialEntityKey={KnownDataEntityKey.CONSUMERS} onNavigate={onNavigate} />,
    );

    expect(await screen.findByText('ACC-1001')).toBeInTheDocument();
    expect(screen.getByText('A*** S***')).toBeInTheDocument();
    expect(screen.getByText('Sensitive fields masked')).toBeInTheDocument();
    expect(screen.getAllByLabelText('Masked protected field').length).toBeGreaterThanOrEqual(1);
  });

  it('routes Interval Readings lakehouse rows to LineageSearchPage on row click', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <DataExplorerPage
        initialEntityKey={KnownDataEntityKey.INTERVAL_READINGS}
        onNavigate={onNavigate}
      />,
    );

    expect(await screen.findByText('M-100')).toBeInTheDocument();
    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByText('M-100'));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/lineage',
      q: 'M-100',
    });
  });

  it('renders Protected Personal Information Masked alert on Consumer RecordDetailPage', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <RecordDetailPage
        entityKey={KnownDataEntityKey.CONSUMERS}
        recordId="ACC-1001"
        onNavigate={onNavigate}
      />,
    );

    expect(await screen.findByText('Protected Personal Information Masked')).toBeInTheDocument();
  });

  it('renders CIM Linked Domain Context on RecordDetailPage Data tab', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <RecordDetailPage
        entityKey={KnownDataEntityKey.METER_ASSETS}
        recordId="ig_mtr_01J9MTR0001"
        onNavigate={onNavigate}
      />,
    );

    expect(await screen.findByText('Linked Domain Context')).toBeInTheDocument();
    expect(screen.getByText('ACC-1001')).toBeInTheDocument();
    expect(screen.getByText('PRM-100')).toBeInTheDocument();
    expect(screen.getByText('SUB-01')).toBeInTheDocument();
    expect(screen.getByText('FDR-7')).toBeInTheDocument();
    expect(screen.getByText('TX-42')).toBeInTheDocument();
  });

  it('opens Replay drawer from RecordDetailPage Pipeline tab', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <RecordDetailPage
        entityKey={KnownDataEntityKey.METER_ASSETS}
        recordId="ig_mtr_01J9MTR0001"
        onNavigate={onNavigate}
      />,
    );

    expect(await screen.findByText('EQ-99881')).toBeInTheDocument();

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('tab', { name: 'Pipeline' }));
    expect(await screen.findByText('Outbound Delivery Overview')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Replay Delivery/i }));
    expect(await screen.findByText('Replay Pipeline Stage')).toBeInTheDocument();
  });

  it('renders METER_EVENTS RecordDetailPage with category/severity/status badges and Meter Events feeder link', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <RecordDetailPage
        entityKey={KnownDataEntityKey.METER_EVENTS}
        recordId="ig_mev_01J9MEV0001"
        onNavigate={onNavigate}
      />,
    );

    expect(
      await screen.findByRole('heading', { name: /HES_LANDIS_GYR-T00001-00001/ }),
    ).toBeInTheDocument();
    expect(screen.getByText('OUTAGE')).toBeInTheDocument();
    expect(screen.getByText('FEEDER')).toBeInTheDocument();
    expect(screen.getAllByText('ESCALATED').length).toBeGreaterThanOrEqual(2);

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: 'Open Feeder FDR-7' }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/explorer',
      entityKey: KnownDataEntityKey.METER_EVENTS,
      q: 'FDR-7',
    });
  });

  it('displays device_commands canonical records cleanly', async () => {
    renderWithCockpit(
      <DataExplorerPage
        initialEntityKey={KnownDataEntityKey.DEVICE_COMMANDS}
        onNavigate={vi.fn()}
      />,
    );

    expect(await screen.findByText('MDM-DISC-001')).toBeInTheDocument();
    expect(screen.getByText('HES_DISCONNECTED')).toBeInTheDocument();
  });
});
