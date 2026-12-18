import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { ConnectionDetailPage } from '../../presentation/pages';
import type { ConnectionDetailTab } from '../../presentation/shared';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

interface ConnectionDetailSearch {
  readonly tab?: ConnectionDetailTab;
}

function validateConnectionDetailSearch(search: Record<string, unknown>): ConnectionDetailSearch {
  return {
    tab:
      search.tab === 'entities' || search.tab === 'inbound-routes'
        ? search.tab
        : undefined,
  };
}

function ConnectionDetailRouteComponent(): React.JSX.Element {
  const { connectionId } = Route.useParams();
  const { tab } = Route.useSearch();
  const onNavigate = useCockpitNavigate();
  return (
    <ConnectionDetailPage
      key={connectionId}
      connectionId={connectionId}
      initialTab={tab ?? 'connection'}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute('/_cockpit/connections/$connectionId')({
  validateSearch: validateConnectionDetailSearch,
  component: ConnectionDetailRouteComponent,
});
