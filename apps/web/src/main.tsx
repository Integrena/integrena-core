import '@fontsource-variable/geist';
import '@fontsource-variable/plus-jakarta-sans';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { createRouter, RouterProvider } from '@tanstack/react-router';
import { AppThemeProvider } from './application';
import React from 'react';
import ReactDOM from 'react-dom/client';
import { CockpitAuthRoot, FailClosedOidcMisconfiguredScreen } from './app/OidcAuthBridge';
import { loadRuntimeConfig } from './app/runtime-config';
import './index.css';
import { CockpitErrorBoundary, CockpitNotFoundView } from './presentation/shared';
import { routeTree } from './routeTree.gen';

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      retry: false,
      refetchOnWindowFocus: false,
    },
  },
});

const router = createRouter({
  routeTree,
  defaultPreload: 'intent',
  defaultNotFoundComponent: () => (
    <CockpitNotFoundView
      onReturnHome={() => {
        void router.navigate({ to: '/' });
      }}
    />
  ),
  defaultErrorComponent: ({ error, reset }) => (
    <CockpitErrorBoundary error={error} reset={reset} />
  ),
});

declare module '@tanstack/react-router' {
  interface Register {
    router: typeof router;
  }
}

const rootElement = document.getElementById('root');
if (!rootElement) {
  throw new Error('Root element #root not found in document');
}

const root = ReactDOM.createRoot(rootElement);

void loadRuntimeConfig()
  .then((runtimeConfig) => {
    root.render(
      <React.StrictMode>
        <AppThemeProvider>
          <QueryClientProvider client={queryClient}>
            <CockpitAuthRoot runtimeConfig={runtimeConfig}>
              <RouterProvider router={router} />
            </CockpitAuthRoot>
          </QueryClientProvider>
        </AppThemeProvider>
      </React.StrictMode>,
    );
  })
  .catch(() => {
    root.render(
      <React.StrictMode>
        <AppThemeProvider>
          <FailClosedOidcMisconfiguredScreen configError="Unexpected error while loading runtime configuration." />
        </AppThemeProvider>
      </React.StrictMode>,
    );
  });
