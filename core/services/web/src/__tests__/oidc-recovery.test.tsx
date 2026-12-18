import { beforeEach, describe, expect, it } from 'vitest';
import {
  type OidcRecoveryClient,
  recoverOidcSessionAfterUnauthorized,
} from '../app/oidc-recovery';

class FakeOidcClient implements OidcRecoveryClient {
  public removeUserCalls = 0;
  public redirectCalls: Array<{
    readonly returnTo: string;
    readonly extraQueryParams?: Record<string, string>;
  }> = [];

  public constructor(
    private readonly silentOutcome:
      | { readonly ok: true; readonly access_token: string; readonly expired: boolean }
      | { readonly ok: false; readonly error: Error },
  ) {}

  public async signinSilent() {
    if (!this.silentOutcome.ok) {
      throw this.silentOutcome.error;
    }
    return this.silentOutcome;
  }

  public async removeUser(): Promise<void> {
    this.removeUserCalls += 1;
  }

  public async signinRedirect(args: {
    readonly state: { readonly returnTo: string };
    readonly extraQueryParams?: Record<string, string>;
  }): Promise<void> {
    this.redirectCalls.push({
      returnTo: args.state.returnTo,
      extraQueryParams: args.extraQueryParams,
    });
  }
}

describe('recoverOidcSessionAfterUnauthorized', () => {
  beforeEach(() => {
    window.sessionStorage.clear();
  });

  it('keeps active session when silent token renewal succeeds', async () => {
    const client = new FakeOidcClient({ ok: true, access_token: 'fresh-jwt', expired: false });
    const recovered = await recoverOidcSessionAfterUnauthorized({
      client,
      audience: 'integrena-api',
      nowMs: () => 100_000,
    });

    expect(recovered).toBe(true);
    expect(client.removeUserCalls).toBe(0);
    expect(client.redirectCalls).toHaveLength(0);
  });

  it('clears user and initiates cooldown-gated signinRedirect when silent renew fails', async () => {
    const client = new FakeOidcClient({ ok: false, error: new Error('login_required') });

    const firstAttempt = await recoverOidcSessionAfterUnauthorized({
      client,
      audience: 'integrena-api',
      nowMs: () => 100_000,
    });
    expect(firstAttempt).toBe(false);
    expect(client.removeUserCalls).toBe(1);
    expect(client.redirectCalls).toHaveLength(1);
    expect(client.redirectCalls[0]?.extraQueryParams).toEqual({ audience: 'integrena-api' });

    const withinCooldown = await recoverOidcSessionAfterUnauthorized({
      client,
      audience: 'integrena-api',
      nowMs: () => 110_000,
    });
    expect(withinCooldown).toBe(false);
    expect(client.removeUserCalls).toBe(2);
    expect(client.redirectCalls).toHaveLength(1);
  });
});
