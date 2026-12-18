import { Loader2 } from 'lucide-react';
import React, { useCallback, useEffect, useMemo, useRef } from 'react';
import { AuthProvider, useAuth } from 'react-oidc-context';
import { OpsCockpitProvider } from '../application';
import { expandClaimsToCapabilities } from '../domain';
import type { OperatorSessionState } from '../ports';
import { EmailFirstSignInView } from './EmailFirstSignInView';
import {
  buildCurrentRelativeLocation,
  extractStringListClaim,
  isSafeRelativeReturnTo,
  OIDC_CALLBACK_PARAMS,
  recoverOidcSessionAfterUnauthorized,
} from './oidc-recovery';

export interface OidcRuntimeConfig {
  readonly authority: string;
  readonly clientId: string;
  readonly redirectUri: string;
  readonly scope: string;
  readonly audience?: string;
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

  const triggerSigninRedirect = useCallback(
    async (loginHint?: string): Promise<void> => {
      const extraQueryParams: Record<string, string> = {};
      if (audience) extraQueryParams.audience = audience;
      if (loginHint && loginHint.trim().length > 0) {
        extraQueryParams.login_hint = loginHint.trim();
      }
      await auth.signinRedirect({
        state: { returnTo: buildCurrentRelativeLocation() },
        extraQueryParams: Object.keys(extraQueryParams).length > 0 ? extraQueryParams : undefined,
      });
    },
    [audience, auth],
  );

  const handleUnauthorized = useCallback(() => {
    if (renewingRef.current) {
      return;
    }
    renewingRef.current = true;
    void (async () => {
      try {
        await recoverOidcSessionAfterUnauthorized({
          client: auth,
          audience,
        });
      } catch {
        // Prevent unhandled rejection when sign-in redirect cannot start
      } finally {
        renewingRef.current = false;
      }
    })();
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
    const capabilities = expandClaimsToCapabilities(rawClaims);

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
          <span>Validating OIDC session…</span>
        </div>
      </div>
    );
  }

  if (!auth.isAuthenticated || !sessionState) {
    return (
      <EmailFirstSignInView
        authError={auth.error ? auth.error.message : null}
        onContinue={(email) => triggerSigninRedirect(email)}
      />
    );
  }

  return (
    <OpsCockpitProvider
      apiBaseUrl={apiBaseUrl}
      initialSession={sessionState}
      onUnauthorized={handleUnauthorized}
      onSignIn={() => {
        void triggerSigninRedirect();
      }}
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
