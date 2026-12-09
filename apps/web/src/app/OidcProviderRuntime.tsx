import { Button, Card, CardContent, CardHeader, CardTitle } from '@integrena/ui';
import { Loader2, ShieldCheck } from 'lucide-react';
import React, { useCallback, useEffect, useMemo, useRef } from 'react';
import { AuthProvider, useAuth } from 'react-oidc-context';
import { OpsCockpitProvider } from '../application';
import { expandUtilityClaimsToCapabilities } from '../domain';
import type { OperatorSessionState } from '../ports';

export interface OidcRuntimeConfig {
  readonly authority: string;
  readonly clientId: string;
  readonly redirectUri: string;
  readonly scope: string;
  readonly audience?: string;
}

const REDIRECT_COOLDOWN_KEY = 'integrena_oidc_401_redirect_ts';
const REDIRECT_COOLDOWN_MS = 30_000;
const OIDC_CALLBACK_PARAMS = ['code', 'state', 'session_state', 'iss', 'error', 'error_description'];

function extractStringListClaim(value: unknown): readonly string[] {
  if (Array.isArray(value)) {
    return value.filter((item): item is string => typeof item === 'string' && item.trim().length > 0);
  }
  if (typeof value === 'string' && value.trim().length > 0) {
    return value.split(/[,\s]+/).filter(Boolean);
  }
  return [];
}

function isSafeRelativeReturnTo(candidate: unknown): candidate is string {
  return (
    typeof candidate === 'string' &&
    candidate.startsWith('/') &&
    !candidate.startsWith('//') &&
    !candidate.includes('\n') &&
    !candidate.includes('\r')
  );
}

function buildCurrentRelativeLocation(): string {
  return `${window.location.pathname}${window.location.search}${window.location.hash}`;
}

function OidcSessionBridge({
  apiBaseUrl,
  utilityId,
  defaultOrgUnitId,
  audience,
  children,
}: {
  readonly apiBaseUrl: string;
  readonly utilityId: string;
  readonly defaultOrgUnitId: string;
  readonly audience?: string;
  readonly children: React.ReactNode;
}): React.JSX.Element {
  const auth = useAuth();
  const renewingRef = useRef(false);

  const triggerSigninRedirect = useCallback(() => {
    void auth.signinRedirect({
      state: { returnTo: buildCurrentRelativeLocation() },
      extraQueryParams: audience ? { audience } : undefined,
    });
  }, [audience, auth]);

  const handleUnauthorized = useCallback(() => {
    if (renewingRef.current) {
      return;
    }
    renewingRef.current = true;
    void auth
      .signinSilent()
      .then(async (renewed) => {
        if (renewed?.access_token && !renewed.expired) {
          return;
        }
        await auth.removeUser();
        const lastRedirect = Number(sessionStorage.getItem(REDIRECT_COOLDOWN_KEY) ?? '0');
        if (Date.now() - lastRedirect > REDIRECT_COOLDOWN_MS) {
          sessionStorage.setItem(REDIRECT_COOLDOWN_KEY, String(Date.now()));
          await auth.signinRedirect({
            state: { returnTo: buildCurrentRelativeLocation() },
            extraQueryParams: audience ? { audience } : undefined,
          });
        }
      })
      .finally(() => {
        renewingRef.current = false;
      });
  }, [audience, auth]);

  const handleSignOut = useCallback(() => {
    void auth.signoutRedirect().catch(async () => {
      await auth.removeUser();
    });
  }, [auth]);

  useEffect(() => {
    const onExpired = () => {
      handleUnauthorized();
    };
    auth.events.addAccessTokenExpired(onExpired);
    return () => {
      auth.events.removeAccessTokenExpired(onExpired);
    };
  }, [auth.events, handleUnauthorized]);

  const user = auth.user;
  const sessionState = useMemo<Partial<OperatorSessionState> | null>(() => {
    if (!user || user.expired) {
      return null;
    }
    const profile = user.profile;
    const rawClaims = [
      ...extractStringListClaim(profile.capabilities),
      ...extractStringListClaim(profile.roles),
    ];
    // Fail-closed: zero recognized capabilities stays empty (no elevated fallback)
    const capabilities = expandUtilityClaimsToCapabilities(rawClaims);

    const orgUnits = extractStringListClaim(profile.org_units);
    const primaryOrgUnit =
      typeof profile.org_unit_id === 'string' && profile.org_unit_id.trim().length > 0
        ? profile.org_unit_id.trim()
        : (orgUnits[0] ?? defaultOrgUnitId);
    const availableOrgUnits = orgUnits.includes(primaryOrgUnit)
      ? orgUnits
      : [primaryOrgUnit, ...orgUnits];

    return {
      isAuthenticated: true,
      isLoading: false,
      authMode: 'oidc',
      subject: profile.sub,
      email: profile.email ?? null,
      utilityId,
      orgUnitId: primaryOrgUnit,
      availableOrgUnits,
      capabilities,
      accessToken: user.access_token,
    };
  }, [defaultOrgUnitId, user, utilityId]);

  // Never unmount the live cockpit during background silent renewal
  if (auth.isLoading && auth.activeNavigator !== 'signinSilent' && !user) {
    return (
      <div className="flex min-h-screen items-center justify-center bg-background">
        <div className="flex items-center gap-2 text-sm text-muted-foreground">
          <Loader2 aria-hidden="true" className="h-4 w-4 animate-spin" />
          <span>Validating utility OIDC session…</span>
        </div>
      </div>
    );
  }

  if (!auth.isAuthenticated || !sessionState) {
    return (
      <div className="flex min-h-screen items-center justify-center bg-background p-4">
        <Card className="w-full max-w-md">
          <CardHeader>
            <CardTitle className="flex items-center gap-2">
              <ShieldCheck aria-hidden="true" className="h-5 w-5 text-primary" />
              <span>Integrena Energy Operations Cockpit</span>
            </CardTitle>
          </CardHeader>
          <CardContent className="space-y-4">
            <p className="text-sm text-muted-foreground">
              Sign in with your utility identity provider (OIDC) to access AMI operations, lineage
              search, and audited replay controls.
            </p>
            {auth.error ? (
              <p role="alert" className="text-xs font-medium text-destructive">
                {auth.error.message}
              </p>
            ) : null}
            <Button type="button" className="w-full" onClick={triggerSigninRedirect}>
              Sign In with Utility SSO
            </Button>
          </CardContent>
        </Card>
      </div>
    );
  }

  return (
    <OpsCockpitProvider
      apiBaseUrl={apiBaseUrl}
      initialSession={sessionState}
      onUnauthorized={handleUnauthorized}
      onSignIn={triggerSigninRedirect}
      onSignOut={handleSignOut}
    >
      {children}
    </OpsCockpitProvider>
  );
}

export default function OidcProviderRuntime({
  oidcConfig,
  apiBaseUrl,
  utilityId = 'utility-cell',
  defaultOrgUnitId = 'opco_root',
  children,
}: {
  readonly oidcConfig: OidcRuntimeConfig;
  readonly apiBaseUrl: string;
  readonly utilityId?: string;
  readonly defaultOrgUnitId?: string;
  readonly children: React.ReactNode;
}): React.JSX.Element {
  return (
    <AuthProvider
      authority={oidcConfig.authority}
      client_id={oidcConfig.clientId}
      redirect_uri={oidcConfig.redirectUri}
      post_logout_redirect_uri={oidcConfig.redirectUri}
      scope={oidcConfig.scope}
      automaticSilentRenew
      onSigninCallback={(user) => {
        const stateObj = user?.state as { readonly returnTo?: unknown } | undefined;
        if (isSafeRelativeReturnTo(stateObj?.returnTo)) {
          window.history.replaceState({}, document.title, stateObj.returnTo);
          return;
        }
        const url = new URL(window.location.href);
        for (const key of OIDC_CALLBACK_PARAMS) {
          url.searchParams.delete(key);
        }
        window.history.replaceState(
          {},
          document.title,
          `${url.pathname}${url.search}${url.hash}`,
        );
      }}
    >
      <OidcSessionBridge
        apiBaseUrl={apiBaseUrl}
        utilityId={utilityId}
        defaultOrgUnitId={defaultOrgUnitId}
        audience={oidcConfig.audience}
      >
        {children}
      </OidcSessionBridge>
    </AuthProvider>
  );
}
