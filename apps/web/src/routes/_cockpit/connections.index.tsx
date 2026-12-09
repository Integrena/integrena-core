import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { ConnectionsHealthPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function ConnectionsIndexRouteComponent(): React.JSX.Element {
  const onNavigate = useCockpitNavigate();
  return <ConnectionsHealthPage onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/connections/')({
  component: ConnectionsIndexRouteComponent,
});
