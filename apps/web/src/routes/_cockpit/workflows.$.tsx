import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { WorkflowDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function WorkflowSplatDetailRouteComponent(): React.JSX.Element {
  const { _splat } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  const workflowId = _splat ?? '';
  return <WorkflowDetailPage workflowId={workflowId} onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/workflows/$')({
  component: WorkflowSplatDetailRouteComponent,
});
