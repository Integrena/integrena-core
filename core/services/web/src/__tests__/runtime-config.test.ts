import { describe, expect, it, vi } from 'vitest';
import { loadRuntimeConfig, resolveRuntimeConfig } from '../app/runtime-config';

describe('resolveRuntimeConfig', () => {
  it('prefers runtime /config.json values over build-time VITE_* env vars', () => {
    const resolved = resolveRuntimeConfig(
      {
        apiBaseUrl: '/api',
        utilityId: 'acme-power',
        defaultOrgUnitId: 'opco_acme',
        orgUnits: ['opco_acme', 'region_east'],
        oidc: {
          authority: 'https://sso.acme.internal/realms/integrena',
          clientId: 'acme-cockpit-web',
          redirectUri: 'https://ops.acme.internal/',
          scope: 'openid profile email groups',
          audience: 'integrena-api',
        },
      },
      {
        VITE_UTILITY_ID: 'baked-default',
        VITE_OIDC_AUTHORITY: 'https://baked.example',
        VITE_OIDC_CLIENT_ID: 'baked-client',
      },
      'https://ops.acme.internal',
    );

    expect(resolved.apiBaseUrl).toBe('/api');
    expect(resolved.utilityId).toBe('acme-power');
    expect(resolved.defaultOrgUnitId).toBe('opco_acme');
    expect(resolved.orgUnits).toEqual(['opco_acme', 'region_east']);
    expect(resolved.oidc).toEqual({
      authority: 'https://sso.acme.internal/realms/integrena',
      clientId: 'acme-cockpit-web',
      redirectUri: 'https://ops.acme.internal/',
      scope: 'openid profile email groups',
      audience: 'integrena-api',
    });
  });

  it('returns null oidc (fail-closed) when authority or clientId is absent', () => {
    const resolved = resolveRuntimeConfig(
      { utilityId: 'acme-power', oidc: { authority: 'https://sso.acme.internal' } },
      {},
      'https://ops.acme.internal',
    );
    expect(resolved.oidc).toBeNull();
    expect(resolved.utilityId).toBe('acme-power');
  });
});

describe('loadRuntimeConfig', () => {
  it('fetches /config.json with cache no-store when present', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(
        JSON.stringify({
          utilityId: 'state-discom',
          oidc: {
            authority: 'https://keycloak.utility.local/realms/integrena',
            clientId: 'cockpit-web',
          },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      ),
    );

    const cfg = await loadRuntimeConfig(fetchMock, {}, 'https://ops.utility.local');
    expect(fetchMock).toHaveBeenCalledWith('/config.json', {
      cache: 'no-store',
      headers: { Accept: 'application/json' },
    });
    expect(cfg.utilityId).toBe('state-discom');
    expect(cfg.oidc?.authority).toBe('https://keycloak.utility.local/realms/integrena');
    expect(cfg.oidc?.redirectUri).toBe('https://ops.utility.local/');
  });

  it('falls back cleanly to VITE_* env on 404 or network failure', async () => {
    const fetch404 = vi.fn<typeof fetch>().mockResolvedValue(new Response('', { status: 404 }));
    const cfg404 = await loadRuntimeConfig(
      fetch404,
      { VITE_UTILITY_ID: 'fallback-utility' },
      'http://localhost:5173',
    );
    expect(cfg404.utilityId).toBe('fallback-utility');
    expect(cfg404.oidc).toBeNull();

    const fetchErr = vi.fn<typeof fetch>().mockRejectedValue(new TypeError('offline'));
    const cfgErr = await loadRuntimeConfig(
      fetchErr,
      { VITE_UTILITY_ID: 'offline-fallback' },
      'http://localhost:5173',
    );
    expect(cfgErr.utilityId).toBe('offline-fallback');
  });

  it('fails closed with diagnostic configError on malformed JSON or HTTP 500', async () => {
    const fetchMalformed = vi
      .fn<typeof fetch>()
      .mockResolvedValue(new Response('{invalid-json', { status: 200 }));
    const cfgMalformed = await loadRuntimeConfig(
      fetchMalformed,
      { VITE_OIDC_AUTHORITY: 'https://baked.example', VITE_OIDC_CLIENT_ID: 'baked-id' },
      'https://ops.acme.internal',
    );
    expect(cfgMalformed.oidc).toBeNull();
    expect(cfgMalformed.configError).toContain('Malformed /config.json');

    const fetch500 = vi.fn<typeof fetch>().mockResolvedValue(new Response('error', { status: 500 }));
    const cfg500 = await loadRuntimeConfig(
      fetch500,
      { VITE_OIDC_AUTHORITY: 'https://baked.example', VITE_OIDC_CLIENT_ID: 'baked-id' },
      'https://ops.acme.internal',
    );
    expect(cfg500.oidc).toBeNull();
    expect(cfg500.configError).toContain('HTTP 500');
  });
});
