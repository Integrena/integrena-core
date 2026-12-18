import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { WorkflowDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function WorkflowDetailRouteComponent(): React.JSX.Element {
  const { workflowId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  return <WorkflowDetailPage workflowId={workflowId} onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/workflows/$workflowId')({
  component: WorkflowDetailRouteComponent,
});
