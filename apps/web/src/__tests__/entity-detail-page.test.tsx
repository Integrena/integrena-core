import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import type { ListConnectionEntityRecordsParams } from '../ports';
import { EntityDetailPage, RecordDetailPage } from '../presentation/pages';
import { cockpitTargetToHref, parseCockpitDeepLink } from '../presentation/shared';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

class RecordingEntityRecordsRepository extends InMemoryOpsCockpitRepository {
  public readonly listConnCalls: ListConnectionEntityRecordsParams[] = [];
  public readonly connDetailCalls: Array<{
    readonly connectionId: string;
    readonly entityId: string;
    readonly recordId: string;
    readonly hasSignal: boolean;
  }> = [];
  public readonly explorerDetailCalls: Array<{
    readonly entityKey: string;
    readonly recordId: string;
  }> = [];

  public override async listConnectionEntityRecords(
    params: ListConnectionEntityRecordsParams,
  ): ReturnType<InMemoryOpsCockpitRepository['listConnectionEntityRecords']> {
    this.listConnCalls.push(params);
    return super.listConnectionEntityRecords(params);
  }

  public override async getConnectionEntityRecordDetail(
    connectionId: string,
    entityId: string,
    recordId: string,
    signal?: AbortSignal,
  ): ReturnType<InMemoryOpsCockpitRepository['getConnectionEntityRecordDetail']> {
    this.connDetailCalls.push({
      connectionId,
      entityId,
      recordId,
      hasSignal: signal instanceof AbortSignal,
    });
    return super.getConnectionEntityRecordDetail(connectionId, entityId, recordId);
  }

  public override async getDataEntityRecordDetail(
    entityKey: string,
    recordId: string,
  ): ReturnType<InMemoryOpsCockpitRepository['getDataEntityRecordDetail']> {
    this.explorerDetailCalls.push({ entityKey, recordId });
    return super.getDataEntityRecordDetail(entityKey, recordId);
  }
}

describe('EntityDetailPage', () => {
  it('renders 4-tab EntityDetailPage scoped to connection data', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <EntityDetailPage
        connectionId="ig_con_local_sap_isu"
        entityId="ig_ent_local_meter_assets"
        onNavigate={onNavigate}
      />,
      { repository: repo },
    );

    expect(await screen.findByText('MeterAssets')).toBeInTheDocument();
    expect(await screen.findByText('M-100')).toBeInTheDocument();
    expect(screen.queryByText('M-200')).not.toBeInTheDocument();

    const user = userEvent.setup();
    await user.click(screen.getByRole('tab', { name: /Schema/ }));
    expect((await screen.findAllByText('meter_serial')).length).toBeGreaterThanOrEqual(2);
    expect(screen.getAllByText('Primary Key').length).toBeGreaterThanOrEqual(1);

    await user.click(screen.getByRole('tab', { name: /Sync Runs/ }));
    expect(await screen.findByText('1. Initial Sync (Historical Backfill)')).toBeInTheDocument();
    expect(screen.getByText('2. Ongoing Sync Runs')).toBeInTheDocument();
    expect(screen.getByText('ig_run_local_001')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /Settings & Watermark/ }));
    expect(await screen.findByText('1. Initial Load (Historical Backfill)')).toBeInTheDocument();
    expect(screen.getByText('2. Ongoing Sync (New Data)')).toBeInTheDocument();
    expect(screen.getByText('Sync Watermark')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Run Full Refresh Once' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Remove Entity' })).toBeInTheDocument();
  });

  it('navigates within connection entity route on record click and returns from connection-scoped detail', async () => {
    const repo = new RecordingEntityRecordsRepository();
    const onNavigate = vi.fn();

    renderWithCockpit(
      <EntityDetailPage
        connectionId="ig_con_local_sap_isu"
        entityId="ig_ent_local_meter_assets"
        onNavigate={onNavigate}
      />,
      { repository: repo },
    );

    const user = userEvent.setup();
    const meterCell = await screen.findByText('M-100');
    await user.click(meterCell);

    expect(repo.listConnCalls.length).toBeGreaterThanOrEqual(1);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId/records/$recordId',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
      recordId: 'ig_mtr_01J9MTR0001',
    });

    const onDetailNavigate = vi.fn();
    renderWithCockpit(
      <RecordDetailPage
        recordId="ig_mtr_01J9MTR0001"
        connectionScope={{
          connectionId: 'ig_con_local_sap_isu',
          entityId: 'ig_ent_local_meter_assets',
          entityLabel: 'MeterAssets',
        }}
        onNavigate={onDetailNavigate}
      />,
      { repository: repo },
    );

    expect(await screen.findByText('Identity Crosswalk (1)')).toBeInTheDocument();
    expect(repo.connDetailCalls).toEqual([
      {
        connectionId: 'ig_con_local_sap_isu',
        entityId: 'ig_ent_local_meter_assets',
        recordId: 'ig_mtr_01J9MTR0001',
        hasSignal: true,
      },
    ]);
    expect(repo.explorerDetailCalls).toHaveLength(0);

    await user.click(screen.getByRole('button', { name: /Back to MeterAssets/ }));
    expect(onDetailNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
    });

    const target = {
      to: '/connections/$connectionId/entities/$entityId/records/$recordId',
      connectionId: 'ig_con_1',
      entityId: 'ig_ent_1',
      recordId: 'ig_rec_1',
    } as const;
    const href = cockpitTargetToHref(target);
    expect(href).toBe('/connections/ig_con_1/entities/ig_ent_1/records/ig_rec_1');
    expect(parseCockpitDeepLink(href)).toEqual(target);

    expect(cockpitTargetToHref({ to: '/connections', tab: 'active' })).toBe(
      '/connections?tab=active',
    );
    expect(parseCockpitDeepLink('/connections?tab=active')).toEqual({
      to: '/connections',
      tab: 'active',
    });
    expect(
      cockpitTargetToHref({ to: '/connections/$connectionId', connectionId: 'c1', tab: 'entities' }),
    ).toBe('/connections/c1?tab=entities');
    expect(parseCockpitDeepLink('/connections/c1?tab=entities')).toEqual({
      to: '/connections/$connectionId',
      connectionId: 'c1',
      tab: 'entities',
    });

    await user.click(screen.getByRole('button', { name: /Back to SAP IS-U Local Simulator/ }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId',
      connectionId: 'ig_con_local_sap_isu',
      tab: 'entities',
    });
  });
});
