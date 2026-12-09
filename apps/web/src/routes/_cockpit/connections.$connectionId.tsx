import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { ConnectionDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function ConnectionDetailRouteComponent(): React.JSX.Element {
  const { connectionId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  return <ConnectionDetailPage connectionId={connectionId} onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/connections/$connectionId')({
  component: ConnectionDetailRouteComponent,
});
