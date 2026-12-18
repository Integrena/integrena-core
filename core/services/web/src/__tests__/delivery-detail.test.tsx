import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { PlatformCapability } from '../domain';
import { DeliveriesPage, DeliveryDetailPage } from '../presentation/pages';
import { renderWithCockpit, SEED_DELIVERIES } from '../testing';

describe('Deliveries & DeliveryDetailPage', () => {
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
});
