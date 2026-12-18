import { createFileRoute, useNavigate } from '@tanstack/react-router';
import React from 'react';
import { LineageSearchPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

interface LineageRouteSearch {
  readonly q?: string;
}

function validateLineageSearch(search: Record<string, unknown>): LineageRouteSearch {
  return {
    q: typeof search.q === 'string' && search.q.trim().length > 0 ? search.q : undefined,
  };
}

function LineageRouteComponent(): React.JSX.Element {
  const { q } = Route.useSearch();
  const navigate = useNavigate();
  const cockpitNavigate = useCockpitNavigate();

  return (
    <LineageSearchPage
      initialQuery={q ?? ''}
      onQueryChange={(nextQuery) => {
        void navigate({
          to: '/lineage',
          search: nextQuery ? { q: nextQuery } : {},
          replace: true,
        });
      }}
      onOpenJob={(jobId) => cockpitNavigate({ to: '/extractions/$jobId', jobId })}
      onNavigate={cockpitNavigate}
    />
  );
}

export const Route = createFileRoute('/_cockpit/lineage')({
  validateSearch: validateLineageSearch,
  component: LineageRouteComponent,
});
