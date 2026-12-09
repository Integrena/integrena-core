import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { ExplorerEntityType, type ExplorerEntityTypeValue } from '../../domain';
import { RecordDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

const VALID_ENTITY_TYPES: readonly ExplorerEntityTypeValue[] = [
  ExplorerEntityType.METER_ASSET,
  ExplorerEntityType.SERVICE_ORDER,
  ExplorerEntityType.WORK_ORDER,
  ExplorerEntityType.SILVER_INTERVAL,
];

function RecordDetailRouteComponent(): React.JSX.Element {
  const { entityType, recordId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  const matched =
    VALID_ENTITY_TYPES.find((t) => t === entityType) ?? ExplorerEntityType.METER_ASSET;
  return <RecordDetailPage entityType={matched} recordId={recordId} onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/explorer/$entityType/$recordId')({
  component: RecordDetailRouteComponent,
});
