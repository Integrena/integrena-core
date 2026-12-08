import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { OutagesPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

interface OutagesRouteSearch {
  readonly feederId?: string;
}

function validateOutagesSearch(search: Record<string, unknown>): OutagesRouteSearch {
  return {
    feederId:
      typeof search.feederId === 'string' && search.feederId.trim().length > 0
        ? search.feederId
        : undefined,
  };
}

function OutagesRouteComponent(): React.JSX.Element {
  const { feederId } = Route.useSearch();
  const cockpitNavigate = useCockpitNavigate();
  return (
    <OutagesPage
      initialFeederId={feederId ?? ''}
      onTraceMeter={(meterSerial) => cockpitNavigate({ to: '/lineage', q: meterSerial })}
    />
  );
}

export const Route = createFileRoute('/_cockpit/outages')({
  validateSearch: validateOutagesSearch,
  component: OutagesRouteComponent,
});
