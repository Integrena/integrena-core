import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { EntityDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function EntityDetailRouteComponent(): React.JSX.Element {
  const { connectionId, entityId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  return (
    <EntityDetailPage
      connectionId={connectionId}
      entityId={entityId}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute('/_cockpit/connections/$connectionId_/entities/$entityId')({
  component: EntityDetailRouteComponent,
});
