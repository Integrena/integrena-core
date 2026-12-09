import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  canOperateCockpit,
  ExplorerEntityType,
  OperatorAuditAction,
  UtilityCapability,
} from '../domain';
import { BatchesPage, DataExplorerPage, RecordDetailPage } from '../presentation/pages';
import { renderWithCockpit } from '../testing';

describe('Phase 7B Data Explorer & Batches screens', () => {
  it('exposes backend-aligned OperatorAuditAction values including connection mutations', () => {
    expect(OperatorAuditAction.REPLAY_EXECUTE).toBe('REPLAY_EXECUTE');
    expect(OperatorAuditAction.CONNECTION_CREATE).toBe('CONNECTION_CREATE');
    expect(OperatorAuditAction.CONNECTION_SYNC_TRIGGER).toBe('CONNECTION_SYNC_TRIGGER');
    expect(OperatorAuditAction.CONNECTION_CHECKPOINT_RESET).toBe('CONNECTION_CHECKPOINT_RESET');
  });

  it('grants cockpit operation capability when OPS_REPLAY_ADMIN is held directly', () => {
    expect(canOperateCockpit(new Set([UtilityCapability.OPS_REPLAY_ADMIN]))).toBe(true);
  });

  it('renders BatchesPage with zero-loss breakdown and opens Replay drawer', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<BatchesPage onNavigate={onNavigate} />);

    expect(await screen.findByText('AMI Batches')).toBeInTheDocument();
    expect(await screen.findByText(/500 raw/)).toBeInTheDocument();

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getAllByRole('button', { name: 'Replay' })[0]);
    expect(await screen.findByText('Replay Pipeline Stage')).toBeInTheDocument();
  });

  it('renders DataExplorerPage across entity tabs and navigates into record detail', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<DataExplorerPage onNavigate={onNavigate} />);

    expect(await screen.findByText('M-100')).toBeInTheDocument();
    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: 'Inspect Pipeline' }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/explorer/$entityType/$recordId',
      entityType: ExplorerEntityType.METER_ASSET,
      recordId: 'ig_mtr_01J9MTR0001',
    });

    await user.click(screen.getByRole('tab', { name: 'Service Orders' }));
    expect(await screen.findByText('CIS-SO-9001')).toBeInTheDocument();
  });

  it('renders RecordDetailPage 4-stage pipeline and triggers Stage 3 Replay', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <RecordDetailPage
        entityType={ExplorerEntityType.METER_ASSET}
        recordId="ig_mtr_01J9MTR0001"
        onNavigate={onNavigate}
      />,
    );

    expect(await screen.findByText('4-Stage Pipeline Status')).toBeInTheDocument();
    expect(screen.getByText('Source / HES Asset')).toBeInTheDocument();
    expect(screen.getByText('Downstream Egress')).toBeInTheDocument();
    expect(screen.getByText('EQ-99881')).toBeInTheDocument();

    const user = userEvent.setup({ delay: null });
    await user.click(screen.getByRole('button', { name: 'Replay Stage 3' }));
    expect(await screen.findByText('Replay Pipeline Stage')).toBeInTheDocument();
  });
});
