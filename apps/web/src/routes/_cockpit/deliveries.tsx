import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { DeliveriesPage } from '../../presentation/pages';

interface DeliveriesRouteSearch {
  readonly correlationId?: string;
}

function validateDeliveriesSearch(search: Record<string, unknown>): DeliveriesRouteSearch {
  return {
    correlationId:
      typeof search.correlationId === 'string' && search.correlationId.trim().length > 0
        ? search.correlationId
        : undefined,
  };
}

function DeliveriesRouteComponent(): React.JSX.Element {
  const { correlationId } = Route.useSearch();
  return <DeliveriesPage initialCorrelationId={correlationId ?? ''} />;
}

export const Route = createFileRoute('/_cockpit/deliveries')({
  validateSearch: validateDeliveriesSearch,
  component: DeliveriesRouteComponent,
});
