import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { KnownDataEntityKey, PlatformCapability } from '../domain';
import {
  DeliveriesPage,
  DeliveryDetailPage,
  WorkflowDetailPage,
} from '../presentation/pages';
import { renderWithCockpit, SEED_DELIVERIES } from '../testing';

describe('Full-Page Pipeline & Delivery Detail Inspectors', () => {
  it('navigates from DeliveriesPage row click to full-page DeliveryDetailPage', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(<DeliveriesPage onNavigate={onNavigate} />, {
      session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
    });

    const firstDelivery = SEED_DELIVERIES[0]!;
    await waitFor(() => {
      expect(screen.getAllByText(firstDelivery.targetSystem).length).toBeGreaterThan(0);
    });

    const rowTarget = screen.getAllByText(firstDelivery.targetSystem)[0]!;
    await user.click(rowTarget);

    expect(onNavigate).toHaveBeenCalledWith({
      to: '/deliveries/$deliveryId',
      deliveryId: firstDelivery.id,
    });
  });

  it('renders full-page DeliveryDetailPage with Request Sent and Destination Response JSON', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    const firstDelivery = SEED_DELIVERIES[0]!;

    renderWithCockpit(
      <DeliveryDetailPage deliveryId={firstDelivery.id} onNavigate={onNavigate} />,
      {
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_REPLAY_ADMIN]),
        },
      },
    );

    await waitFor(() => {
      expect(screen.getByText('Outbound Delivery Overview')).toBeInTheDocument();
    });
    expect(screen.getByText('Outbound Payloads (What We Sent & Response)')).toBeInTheDocument();
    expect(screen.getAllByText('Request Sent').length).toBeGreaterThan(0);
    expect(screen.getAllByText('Destination Response').length).toBeGreaterThan(0);

    const openWorkflowBtn = screen.getByRole('button', { name: /Open Workflow Run/i });
    await user.click(openWorkflowBtn);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/workflows/$workflowId',
      workflowId: `stream-outage_telemetry-${firstDelivery.correlationId}`,
    });
  });

  it('switches WorkflowDetailPage between 3-stage Pipeline stepper and clickable Records tab', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <WorkflowDetailPage workflowId="outage-esc:FDR-NORTH-12" onNavigate={onNavigate} />,
      {
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    await waitFor(() => {
      expect(screen.getByText(/Execution Timeline/i)).toBeInTheDocument();
    });

    // Click stage 1 (Inbound) in the 3-step Pipeline stepper
    await user.click(screen.getByRole('tab', { name: /1\. Inbound/i }));
    expect(await screen.findByText('Inbound Event Overview')).toBeInTheDocument();
    expect(screen.getByText('Inbound Payloads (What We Received & Response)')).toBeInTheDocument();

    // Click stage 3 (Outbound) in the 3-step Pipeline stepper
    await user.click(screen.getByRole('tab', { name: /3\. Outbound/i }));
    expect(await screen.findByText('Outbound Delivery Overview')).toBeInTheDocument();

    // Switch to Records (1) tab and drill into the individual record
    await user.click(screen.getByRole('tab', { name: /Records \(1\)/i }));
    expect(await screen.findByText('MTR-LG-100001')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Inspect/i }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/explorer/$entityKey/$recordId',
      entityKey: KnownDataEntityKey.METER_EVENTS,
      recordId: 'ig_mev_001',
    });
  });
});
