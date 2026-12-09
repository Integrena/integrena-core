import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { CreateConnectionPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

interface CreateConnectionSearch {
  readonly vendor?: string;
}

function validateCreateConnectionSearch(
  search: Record<string, unknown>,
): CreateConnectionSearch {
  return {
    vendor:
      typeof search.vendor === 'string' && search.vendor.trim().length > 0
        ? search.vendor.trim()
        : undefined,
  };
}

function CreateConnectionRouteComponent(): React.JSX.Element {
  const { vendor } = Route.useSearch();
  const onNavigate = useCockpitNavigate();
  return <CreateConnectionPage initialVendor={vendor} onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/connections/new')({
  validateSearch: validateCreateConnectionSearch,
  component: CreateConnectionRouteComponent,
});
