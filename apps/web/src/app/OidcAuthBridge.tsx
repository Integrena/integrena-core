import { Card, CardContent, CardHeader, CardTitle } from '@integrena/ui';
import { Loader2, ShieldAlert } from 'lucide-react';
import React, { Suspense, useMemo } from 'react';
import { DEV_SANDBOX_CAPABILITIES, OpsCockpitProvider } from '../application';
import type { OperatorSessionState } from '../ports';
import type { OidcRuntimeConfig } from './OidcProviderRuntime';

const LazyOidcProviderRuntime = React.lazy(() => import('./OidcProviderRuntime'));

export function resolveOidcConfigFromEnv(): OidcRuntimeConfig | null {
  const authority = import.meta.env.VITE_OIDC_AUTHORITY?.trim();
  const clientId = import.meta.env.VITE_OIDC_CLIENT_ID?.trim();
  if (!authority || !clientId) {
    return null;
  }
  const redirectUri =
    import.meta.env.VITE_OIDC_REDIRECT_URI?.trim() || `${window.location.origin}/`;
  const scope = import.meta.env.VITE_OIDC_SCOPE?.trim() || 'openid profile email';
  const audience = import.meta.env.VITE_OIDC_AUDIENCE?.trim() || undefined;
  return { authority, clientId, redirectUri, scope, audience };
}

export function FailClosedOidcMisconfiguredScreen(): React.JSX.Element {
  return (
    <div className="flex min-h-screen items-center justify-center bg-background p-4">
      <Card className="w-full max-w-lg border-status-critical-border">
        <CardHeader>
          <CardTitle className="flex items-center gap-2 text-status-critical-fg">
            <ShieldAlert aria-hidden="true" className="h-5 w-5" />
            <span>OIDC Authentication Required (Fail-Closed)</span>
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-3 text-sm text-muted-foreground">
          <p>
            This production Energy Operations Cockpit build requires utility OIDC configuration
            before granting access.
          </p>
          <p className="rounded-md border border-border bg-muted/50 p-3 font-mono text-xs text-foreground">
            Set VITE_OIDC_AUTHORITY and VITE_OIDC_CLIENT_ID in the utility cell environment.
          </p>
        </CardContent>
      </Card>
    </div>
  );
}

export interface CockpitAuthRootProps {
  readonly children: React.ReactNode;
  readonly isProdOverride?: boolean;
  readonly oidcConfigOverride?: OidcRuntimeConfig | null;
}

export function CockpitAuthRoot({
  children,
  isProdOverride,
  oidcConfigOverride,
}: CockpitAuthRootProps): React.JSX.Element {
  const apiBaseUrl = import.meta.env.VITE_API_BASE_URL?.trim() || '';
  const oidcConfig =
    oidcConfigOverride !== undefined ? oidcConfigOverride : resolveOidcConfigFromEnv();
  const isProd = isProdOverride ?? import.meta.env.PROD;

  const devSandboxSession = useMemo<Partial<OperatorSessionState>>(
    () => ({
      isAuthenticated: true,
      isLoading: false,
      authMode: 'local_session',
      subject: 'local-dev-operator',
      utilityId: import.meta.env.VITE_UTILITY_ID?.trim() || 'reference-sandbox',
      orgUnitId: import.meta.env.VITE_DEFAULT_ORG_UNIT_ID?.trim() || 'opco_root',
      availableOrgUnits: (
        import.meta.env.VITE_ORG_UNITS?.trim() || 'opco_root,div_north,div_south'
      )
        .split(',')
        .map((s: string) => s.trim())
        .filter(Boolean),
      capabilities: DEV_SANDBOX_CAPABILITIES,
    }),
    [],
  );

  if (!oidcConfig) {
    if (isProd) {
      return <FailClosedOidcMisconfiguredScreen />;
    }
    return (
      <OpsCockpitProvider apiBaseUrl={apiBaseUrl} initialSession={devSandboxSession}>
        {children}
      </OpsCockpitProvider>
    );
  }

  return (
    <Suspense
      fallback={
        <div className="flex min-h-screen items-center justify-center bg-background">
          <div className="flex items-center gap-2 text-sm text-muted-foreground">
            <Loader2 aria-hidden="true" className="h-4 w-4 animate-spin" />
            <span>Initializing utility SSO runtime…</span>
          </div>
        </div>
      }
    >
      <LazyOidcProviderRuntime oidcConfig={oidcConfig} apiBaseUrl={apiBaseUrl}>
        {children}
      </LazyOidcProviderRuntime>
    </Suspense>
  );
}
