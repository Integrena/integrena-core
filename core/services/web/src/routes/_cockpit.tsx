import { createFileRoute, Outlet, useRouterState } from '@tanstack/react-router';
import React from 'react';
import { CockpitShell } from '../presentation/layout/CockpitShell';
import { useCockpitNavigate } from './-use-cockpit-navigate';

function CockpitLayoutRoute(): React.JSX.Element {
  const handleNavigate = useCockpitNavigate();
  const pathname = useRouterState({ select: (state) => state.location.pathname });

  return (
    <CockpitShell activePath={pathname} onNavigate={handleNavigate}>
      <Outlet />
    </CockpitShell>
  );
}

export const Route = createFileRoute('/_cockpit')({
  component: CockpitLayoutRoute,
});
