import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { BatchesPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function BatchesRouteComponent(): React.JSX.Element {
  const onNavigate = useCockpitNavigate();
  return <BatchesPage onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/batches')({
  component: BatchesRouteComponent,
});
