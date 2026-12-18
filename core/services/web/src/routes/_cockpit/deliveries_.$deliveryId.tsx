import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { DeliveryDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function DeliveryDetailRouteComponent(): React.JSX.Element {
  const { deliveryId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  return <DeliveryDetailPage key={deliveryId} deliveryId={deliveryId} onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/deliveries_/$deliveryId')({
  component: DeliveryDetailRouteComponent,
});
