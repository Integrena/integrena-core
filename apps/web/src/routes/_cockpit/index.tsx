import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { HealthOverviewPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function HealthRouteComponent(): React.JSX.Element {
  const handleNavigate = useCockpitNavigate();
  return <HealthOverviewPage onNavigate={handleNavigate} />;
}

export const Route = createFileRoute('/_cockpit/')({
  component: HealthRouteComponent,
});
