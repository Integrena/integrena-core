import type { OidcRuntimeConfig } from './OidcProviderRuntime';

export interface CellRuntimeConfig {
  readonly apiBaseUrl: string;
  readonly utilityId: string;
  readonly defaultOrgUnitId: string;
  readonly orgUnits: readonly string[];
  readonly oidc: OidcRuntimeConfig | null;
  readonly configError?: string;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readTrimmedString(record: Record<string, unknown> | null, key: string): string | undefined {
  if (!record) {
    return undefined;
  }
  const value = record[key];
  if (typeof value !== 'string') {
    return undefined;
  }
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function readStringList(record: Record<string, unknown> | null, key: string): readonly string[] | undefined {
  if (!record) {
    return undefined;
  }
  const value = record[key];
  if (Array.isArray(value)) {
    const cleaned = value
      .filter((item): item is string => typeof item === 'string')
      .map((item) => item.trim())
      .filter((item) => item.length > 0);
    return cleaned.length > 0 ? cleaned : undefined;
  }
  if (typeof value === 'string') {
    const cleaned = value
      .split(',')
      .map((item) => item.trim())
      .filter((item) => item.length > 0);
    return cleaned.length > 0 ? cleaned : undefined;
  }
  return undefined;
}

/**
 * Pure runtime configuration merger: Kubernetes-mounted `/config.json` overrides build-time
 * `VITE_*` env vars so a single immutable `integrena-web` OCI image serves every utility cell.
 */
export function resolveRuntimeConfig(
  rawJson: unknown,
  env: Partial<ImportMetaEnv>,
  origin: string,
): CellRuntimeConfig {
  const root = isPlainRecord(rawJson) ? rawJson : null;
  const oidcObj = root && isPlainRecord(root.oidc) ? root.oidc : null;

  const apiBaseUrl =
    readTrimmedString(root, 'apiBaseUrl') ?? env.VITE_API_BASE_URL?.trim() ?? '';
  const utilityId =
    readTrimmedString(root, 'utilityId') ?? env.VITE_UTILITY_ID?.trim() ?? 'utility-cell';
  const defaultOrgUnitId =
    readTrimmedString(root, 'defaultOrgUnitId') ??
    env.VITE_DEFAULT_ORG_UNIT_ID?.trim() ??
    'opco_root';

  const envOrgUnits = (env.VITE_ORG_UNITS?.trim() || `${defaultOrgUnitId}`)
    .split(',')
    .map((item) => item.trim())
    .filter((item) => item.length > 0);
  const rawOrgUnits = readStringList(root, 'orgUnits') ?? envOrgUnits;
  const orgUnits = rawOrgUnits.includes(defaultOrgUnitId)
    ? rawOrgUnits
    : [defaultOrgUnitId, ...rawOrgUnits];

  const authority =
    readTrimmedString(oidcObj, 'authority') ??
    readTrimmedString(root, 'oidcAuthority') ??
    env.VITE_OIDC_AUTHORITY?.trim();
  const clientId =
    readTrimmedString(oidcObj, 'clientId') ??
    readTrimmedString(root, 'oidcClientId') ??
    env.VITE_OIDC_CLIENT_ID?.trim();

  let oidc: OidcRuntimeConfig | null = null;
  if (authority && clientId) {
    const redirectUri =
      readTrimmedString(oidcObj, 'redirectUri') ??
      readTrimmedString(root, 'oidcRedirectUri') ??
      env.VITE_OIDC_REDIRECT_URI?.trim() ??
      `${origin.replace(/\/$/, '')}/`;
    const scope =
      readTrimmedString(oidcObj, 'scope') ??
      readTrimmedString(root, 'oidcScope') ??
      env.VITE_OIDC_SCOPE?.trim() ??
      'openid profile email';
    const audience =
      readTrimmedString(oidcObj, 'audience') ??
      readTrimmedString(root, 'oidcAudience') ??
      env.VITE_OIDC_AUDIENCE?.trim() ??
      undefined;
    oidc = { authority, clientId, redirectUri, scope, audience };
  }

  return {
    apiBaseUrl,
    utilityId,
    defaultOrgUnitId,
    orgUnits,
    oidc,
  };
}

function buildFailClosedConfigError(message: string): CellRuntimeConfig {
  return {
    apiBaseUrl: '',
    utilityId: 'utility-cell',
    defaultOrgUnitId: 'opco_root',
    orgUnits: ['opco_root'],
    oidc: null,
    configError: message,
  };
}

/**
 * Fetch optional runtime `/config.json` (mounted via ConfigMap in production cells) with
 * `cache: 'no-store'`.
 * - HTTP 404 falls back cleanly to build-time `VITE_*` env (local Vite dev).
 * - HTTP 200 with invalid JSON or non-404 HTTP error fails closed with a diagnostic `configError`.
 */
export async function loadRuntimeConfig(
  fetchFn: typeof fetch = fetch,
  env: Partial<ImportMetaEnv> = import.meta.env,
  origin: string = window.location.origin,
): Promise<CellRuntimeConfig> {
  // In local Vite dev mode, avoid an avoidable 404 console error for the production-only ConfigMap mount.
  if (env.DEV && fetchFn === fetch) {
    return resolveRuntimeConfig(null, env, origin);
  }

  let response: Response;
  try {
    response = await fetchFn('/config.json', {
      cache: 'no-store',
      headers: { Accept: 'application/json' },
    });
  } catch {
    return resolveRuntimeConfig(null, env, origin);
  }

  if (response.status === 404) {
    return resolveRuntimeConfig(null, env, origin);
  }

  if (!response.ok) {
    return buildFailClosedConfigError(
      `Failed to load /config.json (HTTP ${response.status}). Check nginx ConfigMap mount permissions.`,
    );
  }

  try {
    const payload: unknown = await response.json();
    if (!isPlainRecord(payload)) {
      return buildFailClosedConfigError(
        'Invalid /config.json payload: root JSON value must be an object.',
      );
    }
    return resolveRuntimeConfig(payload, env, origin);
  } catch {
    return buildFailClosedConfigError(
      'Malformed /config.json syntax: failed to parse JSON runtime configuration.',
    );
  }
}
