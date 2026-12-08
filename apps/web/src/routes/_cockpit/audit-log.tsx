import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { AuditLogPage } from '../../presentation/pages';

function AuditLogRouteComponent(): React.JSX.Element {
  return <AuditLogPage />;
}

export const Route = createFileRoute('/_cockpit/audit-log')({
  component: AuditLogRouteComponent,
});
