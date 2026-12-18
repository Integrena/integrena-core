const REDIRECT_COOLDOWN_KEY = 'integrena_oidc_401_redirect_ts';
const REDIRECT_COOLDOWN_MS = 30_000;

export const OIDC_CALLBACK_PARAMS = [
  'code',
  'state',
  'session_state',
  'iss',
  'error',
  'error_description',
] as const;

export function extractStringListClaim(value: unknown): readonly string[] {
  if (Array.isArray(value)) {
    return value.filter((item): item is string => typeof item === 'string' && item.trim().length > 0);
  }
  if (typeof value === 'string' && value.trim().length > 0) {
    return value.split(/[,\s]+/).filter(Boolean);
  }
  return [];
}

export function isSafeRelativeReturnTo(candidate: unknown): candidate is string {
  return (
    typeof candidate === 'string' &&
    candidate.startsWith('/') &&
    !candidate.startsWith('//') &&
    !candidate.includes('\n') &&
    !candidate.includes('\r')
  );
}

export function buildCurrentRelativeLocation(): string {
  return `${window.location.pathname}${window.location.search}${window.location.hash}`;
}

export interface OidcRecoveryClient {
  readonly signinSilent: () => Promise<
    { readonly access_token?: string; readonly expired?: boolean } | null | undefined
  >;
  readonly removeUser: () => Promise<void>;
  readonly signinRedirect: (args: {
    readonly state: { readonly returnTo: string };
    readonly extraQueryParams?: Record<string, string>;
  }) => Promise<void>;
}

export async function recoverOidcSessionAfterUnauthorized({
  client,
  audience,
  nowMs = Date.now,
}: {
  readonly client: OidcRecoveryClient;
  readonly audience?: string;
  readonly nowMs?: () => number;
}): Promise<boolean> {
  let renewed: { readonly access_token?: string; readonly expired?: boolean } | null | undefined =
    null;
  try {
    renewed = await client.signinSilent();
  } catch {
    // Silent renew failed (e.g., login_required / iframe timeout); fall through to sign-in redirect.
  }
  if (renewed?.access_token && !renewed.expired) {
    return true;
  }
  await client.removeUser();
  let lastRedirect = 0;
  try {
    lastRedirect = Number(sessionStorage.getItem(REDIRECT_COOLDOWN_KEY) ?? '0');
  } catch {
    // Ignore restricted storage access
  }
  const now = nowMs();
  if (now - lastRedirect > REDIRECT_COOLDOWN_MS) {
    try {
      sessionStorage.setItem(REDIRECT_COOLDOWN_KEY, String(now));
    } catch {
      // Ignore restricted storage access
    }
    await client.signinRedirect({
      state: { returnTo: buildCurrentRelativeLocation() },
      extraQueryParams: audience ? { audience } : undefined,
    });
  }
  return false;
}
