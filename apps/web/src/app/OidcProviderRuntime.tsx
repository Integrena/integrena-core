import { Button, Input, Label } from '@integrena/ui';
import { AlertCircle, Loader2, Zap } from 'lucide-react';
import React, { type FormEvent, useCallback, useEffect, useId, useMemo, useRef, useState } from 'react';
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

const EMAIL_PATTERN = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

function EmailFirstSignInView({
  authError,
  onContinue,
}: {
  readonly authError: string | null;
  readonly onContinue: (email: string) => Promise<void>;
}): React.JSX.Element {
  const emailInputId = useId();
  const errorMessageId = useId();
  const [email, setEmail] = useState('');
  const [validationError, setValidationError] = useState<string | null>(null);
  const [isSubmitting, setIsSubmitting] = useState(false);

  const displayedError = validationError ?? authError;

  const handleSubmit = async (event: FormEvent<HTMLFormElement>): Promise<void> => {
    event.preventDefault();
    const trimmed = email.trim();
    if (!EMAIL_PATTERN.test(trimmed)) {
      setValidationError('Enter a valid work email address.');
      return;
    }
    setValidationError(null);
    setIsSubmitting(true);
    try {
      await onContinue(trimmed);
    } catch (error) {
      setValidationError(
        error instanceof Error ? error.message : 'Unable to start sign-in redirect.',
      );
    } finally {
      setIsSubmitting(false);
    }
  };

  return (
    <main className="flex min-h-screen flex-col items-center justify-center bg-muted/40 px-4">
      <div className="w-full max-w-md rounded-2xl border border-border bg-card p-8 shadow-sm">
        <div className="mx-auto mb-6 flex h-12 w-12 items-center justify-center rounded-xl bg-gradient-to-br from-indigo-500 to-indigo-600 text-white shadow-md shadow-indigo-500/20">
          <Zap aria-hidden="true" className="h-6 w-6" />
        </div>

        <div className="mb-6 text-center">
          <h1 className="text-2xl font-bold tracking-tight text-foreground">
            Sign in to Integrena
          </h1>
        </div>

        <form onSubmit={(event) => void handleSubmit(event)} noValidate className="space-y-4">
          <div className="space-y-1.5 text-left">
            <Label htmlFor={emailInputId} className="text-sm font-medium text-foreground">
              Work email
            </Label>
            <Input
              id={emailInputId}
              name="email"
              type="email"
              inputMode="email"
              autoComplete="username email"
              autoCapitalize="none"
              autoCorrect="off"
              spellCheck={false}
              required
              disabled={isSubmitting}
              value={email}
              onChange={(event) => {
                setEmail(event.target.value);
                if (validationError) setValidationError(null);
              }}
              placeholder="name@company.com"
              aria-invalid={Boolean(displayedError)}
              aria-describedby={displayedError ? errorMessageId : undefined}
              className="h-11 rounded-xl px-3.5 text-sm"
            />
          </div>

          {displayedError ? (
            <p
              id={errorMessageId}
              role="alert"
              className="flex items-start gap-2 rounded-lg border border-status-critical-border bg-status-critical-bg px-3 py-2 text-left text-xs font-medium text-status-critical-fg"
            >
              <AlertCircle aria-hidden="true" className="mt-0.5 h-3.5 w-3.5 shrink-0" />
              <span>{displayedError}</span>
            </p>
          ) : null}

          <Button
            type="submit"
            disabled={isSubmitting}
            className="h-11 w-full rounded-xl text-sm font-semibold shadow-sm"
          >
            {isSubmitting ? 'Continuing...' : 'Continue'}
          </Button>
        </form>
      </div>
    </main>
  );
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
        let renewed = null;
        try {
          renewed = await auth.signinSilent();
        } catch {
          // Silent renew failed (e.g., login_required / iframe timeout); fall through to sign-in redirect.
        }
        if (renewed?.access_token && !renewed.expired) {
          return;
        }
        await auth.removeUser();
        let lastRedirect = 0;
        try {
          lastRedirect = Number(sessionStorage.getItem(REDIRECT_COOLDOWN_KEY) ?? '0');
        } catch {
          // Ignore restricted storage access
        }
        if (Date.now() - lastRedirect > REDIRECT_COOLDOWN_MS) {
          try {
            sessionStorage.setItem(REDIRECT_COOLDOWN_KEY, String(Date.now()));
          } catch {
            // Ignore restricted storage access
          }
          await auth.signinRedirect({
            state: { returnTo: buildCurrentRelativeLocation() },
            extraQueryParams: audience ? { audience } : undefined,
          });
        }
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
      onSignIn={() => { void triggerSigninRedirect(); }}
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
