import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { ConnectionsHealthPage } from '../../presentation/pages';
import type { ConnectionsHubTab } from '../../presentation/shared';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

interface ConnectionsIndexSearch {
  readonly tab?: ConnectionsHubTab;
}

function validateConnectionsIndexSearch(search: Record<string, unknown>): ConnectionsIndexSearch {
  return {
    tab: search.tab === 'active' ? 'active' : undefined,
  };
}

function ConnectionsIndexRouteComponent(): React.JSX.Element {
  const { tab } = Route.useSearch();
  const onNavigate = useCockpitNavigate();
  return <ConnectionsHealthPage initialTab={tab ?? 'catalog'} onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/connections/')({
  validateSearch: validateConnectionsIndexSearch,
  component: ConnectionsIndexRouteComponent,
});
