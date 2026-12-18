import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { QuarantineWorkbenchPage } from '../../presentation/pages';

interface QuarantineRouteSearch {
  readonly batchId?: string;
}

function validateQuarantineSearch(search: Record<string, unknown>): QuarantineRouteSearch {
  return {
    batchId:
      typeof search.batchId === 'string' && search.batchId.trim().length > 0
        ? search.batchId
        : undefined,
  };
}

function QuarantineRouteComponent(): React.JSX.Element {
  const { batchId } = Route.useSearch();
  return <QuarantineWorkbenchPage initialBatchId={batchId ?? ''} />;
}

export const Route = createFileRoute('/_cockpit/quarantine')({
  validateSearch: validateQuarantineSearch,
  component: QuarantineRouteComponent,
});
