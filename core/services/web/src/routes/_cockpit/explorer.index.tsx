import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { KnownDataEntityKey } from '../../domain';
import { DataExplorerPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

interface ExplorerRouteSearch {
  readonly entityKey?: string;
  readonly q?: string;
  readonly batchId?: string;
}

function validateExplorerSearch(search: Record<string, unknown>): ExplorerRouteSearch {
  const rawKey = typeof search.entityKey === 'string' ? search.entityKey.trim() : '';
  return {
    entityKey: rawKey.length > 0 ? rawKey.toLowerCase() : undefined,
    q: typeof search.q === 'string' && search.q.trim().length > 0 ? search.q : undefined,
    batchId:
      typeof search.batchId === 'string' && search.batchId.trim().length > 0
        ? search.batchId
        : undefined,
  };
}

function ExplorerRouteComponent(): React.JSX.Element {
  const { entityKey, q, batchId } = Route.useSearch();
  const onNavigate = useCockpitNavigate();
  return (
    <DataExplorerPage
      initialEntityKey={entityKey ?? KnownDataEntityKey.METER_ASSETS}
      initialQuery={q ?? ''}
      initialBatchId={batchId ?? ''}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute('/_cockpit/explorer/')({
  validateSearch: validateExplorerSearch,
  component: ExplorerRouteComponent,
});
