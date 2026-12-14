import { Toaster } from '@integrena/ui';
import { createRootRoute, Outlet } from '@tanstack/react-router';
import React from 'react';
import { useAppTheme } from '../application';

function RootLayout(): React.JSX.Element {
  const { resolvedTheme } = useAppTheme();

  return (
    <>
      <Outlet />
      <Toaster richColors position="bottom-right" theme={resolvedTheme} />
    </>
  );
}

export const Route = createRootRoute({
  component: RootLayout,
});
