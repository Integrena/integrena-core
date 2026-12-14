import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  ConnectionDetailPage,
  ConnectionsHealthPage,
  CreateConnectionPage,
  EntityDetailPage,
  RecordDetailPage,
} from '../presentation/pages';
import { cockpitTargetToHref, parseCockpitDeepLink } from '../presentation/shared';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Connections Hub, 2-Tab Connection Detail, and 4-Tab Entity Detail UI', () => {
  it('renders Catalog first and switches to Active Connections second', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(<ConnectionsHealthPage onNavigate={onNavigate} />);

    expect(await screen.findByText('SAP IS-U / S/4HANA Utilities ERP')).toBeInTheDocument();
    expect(screen.getByText('Oracle Utilities Meter Data Management')).toBeInTheDocument();

    const user = userEvent.setup();
    const connectButtons = screen.getAllByRole('button', { name: /Connect|Add Another/ });
    expect(connectButtons.length).toBeGreaterThanOrEqual(2);
    await user.click(connectButtons[0]!);
    expect(onNavigate).toHaveBeenCalledWith({ to: '/connections/new', vendor: 'landis_gyr' });

    await user.click(screen.getByRole('tab', { name: /Active Connections/ }));
    expect(onNavigate).toHaveBeenCalledWith({ to: '/connections', tab: 'active' });
    expect(await screen.findByText('SAP IS-U Local Simulator')).toBeInTheDocument();
    expect(screen.getByText('Landis+Gyr Command Center (North)')).toBeInTheDocument();
  });

  it('creates a new utility connection via CreateConnectionPage using secret_ref only', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(<CreateConnectionPage initialVendor="sap_isu" onNavigate={onNavigate} />, {
      repository: repo,
    });

    await waitFor(() => {
      expect(screen.getByLabelText('Connection Name')).toHaveValue(
        'SAP IS-U / S/4HANA Utilities ERP',
      );
    });

    const user = userEvent.setup();
    await user.clear(screen.getByLabelText('Slug'));
    await user.type(screen.getByLabelText('Slug'), 'sap-isu-qa');
    await user.type(screen.getByLabelText('Secret Reference Key'), 'sap_qa_oauth');
    await user.click(screen.getByRole('button', { name: 'Save & Continue' }));

    await waitFor(() => {
      expect(onNavigate).toHaveBeenCalledWith(
        expect.objectContaining({ to: '/connections/$connectionId' }),
      );
    });
  });

  it('renders Connection tab paired with the 8-column Entities tab', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <ConnectionDetailPage connectionId="ig_con_local_sap_isu" onNavigate={onNavigate} />,
      { repository: repo },
    );

    expect(await screen.findByText('SAP IS-U Local Simulator')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'Connection' })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Entities \(1\)/ })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /Sync Runs/ })).not.toBeInTheDocument();

    // Edit connection name in the default Connection tab
    const user = userEvent.setup();
    const nameInput = screen.getByLabelText('Connection Name');
    expect(nameInput).toHaveValue('SAP IS-U Local Simulator');
    await user.clear(nameInput);
    await user.type(nameInput, 'SAP IS-U Production');
    await user.click(screen.getByRole('button', { name: 'Save Changes' }));
    expect(await screen.findByText('SAP IS-U Production')).toBeInTheDocument();

    // Switch to Entities tab, verify no redundant Active toggle, discover & add mapped entities
    await user.click(screen.getByRole('tab', { name: /Entities/ }));
    expect(await screen.findByText('MeterAssets')).toBeInTheDocument();
    expect(screen.queryByRole('switch')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Discover Entities' }));
    expect(await screen.findByText('ServiceOrders')).toBeInTheDocument();
    expect(screen.getByText('WorkOrders')).toBeInTheDocument();
    expect(screen.getByText('Not yet supported')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Add Selected/ }));
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });

    // Clicking entity name navigates to Entity Detail (never /explorer)
    await user.click(screen.getByRole('button', { name: 'MeterAssets' }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
    });

    // Clicking Stop cancels active/scheduled sync cleanly
    await user.click(screen.getByRole('button', { name: 'Stop sync for MeterAssets' }));
    await waitFor(() => {
      expect(
        screen.queryByRole('button', { name: 'Stop sync for MeterAssets' }),
      ).not.toBeInTheDocument();
    });

    // Clicking Back to Connections returns to the Active Connections tab
    await user.click(screen.getByRole('button', { name: /Back to Connections/ }));
    expect(onNavigate).toHaveBeenCalledWith({ to: '/connections', tab: 'active' });
  });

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

    // Data tab shows ONLY connection-scoped meter M-100, NOT M-200 from conn_oracle_mdm
    expect(await screen.findByText('M-100')).toBeInTheDocument();
    expect(screen.queryByText('M-200')).not.toBeInTheDocument();

    const user = userEvent.setup();
    await user.click(screen.getByRole('tab', { name: /Schema/ }));
    expect((await screen.findAllByText('meter_serial')).length).toBeGreaterThanOrEqual(2);
    expect(screen.getAllByText('Primary Key').length).toBeGreaterThanOrEqual(1);

    await user.click(screen.getByRole('tab', { name: /Sync Runs/ }));
    expect(await screen.findByText('ig_run_local_001')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /Settings & Watermark/ }));
    expect(await screen.findByText('Sync Watermark')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Remove Entity' })).toBeInTheDocument();
  });

  it('navigates within connection entity route on record click and returns from connection-scoped detail', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const listConnSpy = vi.spyOn(repo, 'listConnectionEntityRecords');
    const getConnDetailSpy = vi.spyOn(repo, 'getConnectionEntityRecordDetail');
    const getExplorerDetailSpy = vi.spyOn(repo, 'getDataEntityRecordDetail');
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

    expect(listConnSpy).toHaveBeenCalled();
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
    expect(getConnDetailSpy).toHaveBeenCalledWith(
      'ig_con_local_sap_isu',
      'ig_ent_local_meter_assets',
      'ig_mtr_01J9MTR0001',
      expect.any(AbortSignal),
    );
    expect(getExplorerDetailSpy).not.toHaveBeenCalled();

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

    // EntityDetailPage Back button returns to Connection's Entities tab
    await user.click(screen.getByRole('button', { name: /Back to SAP IS-U Local Simulator/ }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId',
      connectionId: 'ig_con_local_sap_isu',
      tab: 'entities',
    });
  });
});
