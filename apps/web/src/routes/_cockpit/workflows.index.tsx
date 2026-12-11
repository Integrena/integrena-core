import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { WorkflowsPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function WorkflowsIndexRouteComponent(): React.JSX.Element {
  const onNavigate = useCockpitNavigate();
  return <WorkflowsPage onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/workflows/')({
  component: WorkflowsIndexRouteComponent,
});
