import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { RecordDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function ConnectionEntityRecordDetailRouteComponent(): React.JSX.Element {
  const { connectionId, entityId, recordId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  return (
    <RecordDetailPage
      recordId={recordId}
      connectionScope={{ connectionId, entityId }}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute(
  '/_cockpit/connections/$connectionId_/entities/$entityId_/records/$recordId',
)({
  component: ConnectionEntityRecordDetailRouteComponent,
});
