import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { ConnectionsHealthPage } from '../../presentation/pages';

function ConnectionsRouteComponent(): React.JSX.Element {
  return <ConnectionsHealthPage />;
}

export const Route = createFileRoute('/_cockpit/connections')({
  component: ConnectionsRouteComponent,
});
