import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { NotificationsPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function NotificationsRouteComponent(): React.JSX.Element {
  const onNavigate = useCockpitNavigate();
  return <NotificationsPage onNavigate={onNavigate} />;
}

export const Route = createFileRoute('/_cockpit/notifications')({
  component: NotificationsRouteComponent,
});
