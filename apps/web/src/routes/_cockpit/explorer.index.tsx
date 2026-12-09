import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { ExplorerEntityType, type ExplorerEntityTypeValue } from '../../domain';
import { DataExplorerPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

interface ExplorerRouteSearch {
  readonly entityType?: ExplorerEntityTypeValue;
  readonly q?: string;
  readonly batchId?: string;
}

const VALID_ENTITY_TYPES: readonly ExplorerEntityTypeValue[] = [
  ExplorerEntityType.METER_ASSET,
  ExplorerEntityType.SERVICE_ORDER,
  ExplorerEntityType.WORK_ORDER,
  ExplorerEntityType.SILVER_INTERVAL,
];

function validateExplorerSearch(search: Record<string, unknown>): ExplorerRouteSearch {
  const rawType = typeof search.entityType === 'string' ? search.entityType.trim() : '';
  const matchedType = VALID_ENTITY_TYPES.find((t) => t === rawType);
  return {
    entityType: matchedType,
    q: typeof search.q === 'string' && search.q.trim().length > 0 ? search.q : undefined,
    batchId:
      typeof search.batchId === 'string' && search.batchId.trim().length > 0
        ? search.batchId
        : undefined,
  };
}

function ExplorerRouteComponent(): React.JSX.Element {
  const { entityType, q, batchId } = Route.useSearch();
  const onNavigate = useCockpitNavigate();
  return (
    <DataExplorerPage
      initialEntityType={entityType ?? ExplorerEntityType.METER_ASSET}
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
