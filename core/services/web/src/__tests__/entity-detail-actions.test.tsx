import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { CanonicalSyncEntityType, SyncFromWindow, SyncMode, SyncStrategy } from '../domain';
import { EntityDetailPage } from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('EntityDetailPage paused toggle and CUSTOM sync window', () => {
  it('supports resuming a paused entity and renders CUSTOM Backfill Start input', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const saved = await repo.saveConnectionEntities('ig_con_local_sap_isu', [
      {
        sourceEntityName: 'ConsumersCustom',
        canonicalEntityType: CanonicalSyncEntityType.CONSUMER,
        isEnabled: false,
        syncMode: SyncMode.MANUAL,
        syncStrategy: SyncStrategy.INCREMENTAL,
        syncFrom: SyncFromWindow.CUSTOM,
        syncFromAtUtc: '2026-01-15T08:30:00Z',
        scheduleInterval: null,
        entitySchema: null,
      },
    ]);
    expect(saved.ok).toBe(true);
    const customEntity = saved.ok
      ? saved.value.find((e) => e.sourceEntityName === 'ConsumersCustom')
      : undefined;
    if (!customEntity) {
      throw new Error('Expected saved ConsumersCustom entity');
    }

    const user = userEvent.setup();
    renderWithCockpit(
      <EntityDetailPage
        connectionId="ig_con_local_sap_isu"
        entityId={customEntity.id}
        onNavigate={() => undefined}
      />,
      { repository: repo },
    );

    expect(await screen.findByText('ConsumersCustom')).toBeInTheDocument();
    const resumeBtn = await screen.findByRole('button', { name: 'Resume' });
    await user.click(resumeBtn);
    expect(await screen.findByRole('button', { name: 'Pause' })).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /Settings & Watermark/ }));
    expect(await screen.findByLabelText(/Backfill Start \(UTC\)/)).toBeInTheDocument();
  });
});
