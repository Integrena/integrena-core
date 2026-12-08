import { Toaster } from '@integrena/ui';
import { createRootRoute, Outlet } from '@tanstack/react-router';
import React from 'react';

function RootLayout(): React.JSX.Element {
  return (
    <>
      <Outlet />
      <Toaster richColors position="bottom-right" />
    </>
  );
}

export const Route = createRootRoute({
  component: RootLayout,
});
