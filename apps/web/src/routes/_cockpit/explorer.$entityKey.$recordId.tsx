import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { RecordDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function RecordDetailRouteComponent(): React.JSX.Element {
  const { entityKey, recordId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  return <RecordDetailPage entityKey={entityKey} recordId={recordId} onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/explorer/$entityKey/$recordId')({
  component: RecordDetailRouteComponent,
});
