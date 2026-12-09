import { Card, CardContent, CardHeader, CardTitle } from '@integrena/ui';
import { Loader2, ShieldAlert } from 'lucide-react';
import React, { Suspense, useMemo } from 'react';
import { DEV_SANDBOX_CAPABILITIES, OpsCockpitProvider } from '../application';
import type { OperatorSessionState } from '../ports';
import type { OidcRuntimeConfig } from './OidcProviderRuntime';
import { type CellRuntimeConfig, resolveRuntimeConfig } from './runtime-config';

const LazyOidcProviderRuntime = React.lazy(() => import('./OidcProviderRuntime'));

export function FailClosedOidcMisconfiguredScreen({
  configError,
}: {
  readonly configError?: string;
} = {}): React.JSX.Element {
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
          {configError ? (
            <p role="alert" className="rounded-md border border-status-critical-border bg-destructive/10 p-3 font-mono text-xs text-status-critical-fg">
              {configError}
            </p>
          ) : null}
          <p className="rounded-md border border-border bg-muted/50 p-3 font-mono text-xs text-foreground">
            Mount /config.json with oidc.authority and oidc.clientId (or set VITE_OIDC_AUTHORITY
            and VITE_OIDC_CLIENT_ID).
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
  readonly runtimeConfig?: CellRuntimeConfig;
}

export function CockpitAuthRoot({
  children,
  isProdOverride,
  oidcConfigOverride,
  runtimeConfig,
}: CockpitAuthRootProps): React.JSX.Element {
  const effectiveConfig = useMemo<CellRuntimeConfig>(
    () =>
      runtimeConfig ??
      resolveRuntimeConfig(null, import.meta.env, window.location.origin),
    [runtimeConfig],
  );
  const apiBaseUrl = effectiveConfig.apiBaseUrl;
  const oidcConfig =
    oidcConfigOverride !== undefined ? oidcConfigOverride : effectiveConfig.oidc;
  const isProd = isProdOverride ?? import.meta.env.PROD;

  const devSandboxSession = useMemo<Partial<OperatorSessionState>>(
    () => ({
      isAuthenticated: true,
      isLoading: false,
      authMode: 'local_session',
      subject: 'local-dev-operator',
      utilityId:
        effectiveConfig.utilityId === 'utility-cell'
          ? 'reference-sandbox'
          : effectiveConfig.utilityId,
      orgUnitId: effectiveConfig.defaultOrgUnitId,
      availableOrgUnits:
        effectiveConfig.orgUnits.length > 1
          ? effectiveConfig.orgUnits
          : [effectiveConfig.defaultOrgUnitId, 'div_north', 'div_south'],
      capabilities: DEV_SANDBOX_CAPABILITIES,
    }),
    [effectiveConfig.defaultOrgUnitId, effectiveConfig.orgUnits, effectiveConfig.utilityId],
  );

  if (!oidcConfig) {
    if (isProd || effectiveConfig.configError) {
      return <FailClosedOidcMisconfiguredScreen configError={effectiveConfig.configError} />;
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
      <LazyOidcProviderRuntime
        oidcConfig={oidcConfig}
        apiBaseUrl={apiBaseUrl}
        utilityId={effectiveConfig.utilityId}
        defaultOrgUnitId={effectiveConfig.defaultOrgUnitId}
      >
        {children}
      </LazyOidcProviderRuntime>
    </Suspense>
  );
}
