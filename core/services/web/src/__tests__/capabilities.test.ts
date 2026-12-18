import { describe, expect, it } from 'vitest';
import {
  canExecuteReplay,
  canOperateCockpit,
  canViewAuditLog,
  expandClaimsToCapabilities,
  hasCapability,
  StandardPlatformRole,
  PlatformCapability,
} from '../domain';

describe('PlatformCapability guards', () => {
  it('grants viewer capability explicitly without elevating replay privileges', () => {
    const viewer = new Set<string>([PlatformCapability.OPS_VIEWER]);
    expect(hasCapability(viewer, PlatformCapability.OPS_VIEWER)).toBe(true);
    expect(canOperateCockpit(viewer)).toBe(false);
    expect(canExecuteReplay(viewer)).toBe(false);
    expect(canViewAuditLog(viewer)).toBe(false);
  });

  it('allows ops_operator to reprocess quarantine without replay admin', () => {
    const operator = new Set<string>([PlatformCapability.OPS_OPERATOR]);
    expect(canOperateCockpit(operator)).toBe(true);
    expect(canExecuteReplay(operator)).toBe(false);
  });

  it('allows ops_replay_admin to operate cockpit and execute replays', () => {
    const admin = new Set<string>([PlatformCapability.OPS_REPLAY_ADMIN]);
    expect(canOperateCockpit(admin)).toBe(true);
    expect(canExecuteReplay(admin)).toBe(true);
    expect(canViewAuditLog(admin)).toBe(false);
  });

  it('restricts audit log viewing to security_auditor capability', () => {
    const auditor = new Set<string>([PlatformCapability.SECURITY_AUDITOR]);
    expect(canViewAuditLog(auditor)).toBe(true);
    expect(canOperateCockpit(auditor)).toBe(false);
  });

  it('rejects ungranted wildcard claims (fail-closed)', () => {
    const wildcard = new Set<string>(['*']);
    expect(canOperateCockpit(wildcard)).toBe(false);
    expect(canExecuteReplay(wildcard)).toBe(false);
    expect(canViewAuditLog(wildcard)).toBe(false);
  });

  it('expands StandardPlatformRole IDs into exact PlatformCapability sets', () => {
    const fromReplayAdmin = expandClaimsToCapabilities([
      StandardPlatformRole.OPS_REPLAY_ADMIN,
    ]);
    expect(hasCapability(fromReplayAdmin, PlatformCapability.OPS_VIEWER)).toBe(true);
    expect(hasCapability(fromReplayAdmin, PlatformCapability.OPS_OPERATOR)).toBe(true);
    expect(hasCapability(fromReplayAdmin, PlatformCapability.OPS_REPLAY_ADMIN)).toBe(true);
    expect(hasCapability(fromReplayAdmin, PlatformCapability.SECURITY_AUDITOR)).toBe(false);

    const fromAuditor = expandClaimsToCapabilities([StandardPlatformRole.SECURITY_AUDITOR]);
    expect(hasCapability(fromAuditor, PlatformCapability.SECURITY_AUDITOR)).toBe(true);
    expect(canOperateCockpit(fromAuditor)).toBe(false);
  });

  it('expands vertical extension roles and custom string capabilities without wildcards', () => {
    const customCaps = expandClaimsToCapabilities(
      ['role_energy_dispatcher', 'vertical:custom:read', '*'],
      new Set(['vertical:custom:read', 'energy:disconnect:execute']),
      {
        role_energy_dispatcher: [
          PlatformCapability.OPS_VIEWER,
          'energy:disconnect:execute',
        ],
      },
    );
    expect(hasCapability(customCaps, PlatformCapability.OPS_VIEWER)).toBe(true);
    expect(hasCapability(customCaps, 'energy:disconnect:execute')).toBe(true);
    expect(hasCapability(customCaps, 'vertical:custom:read')).toBe(true);
    expect(hasCapability(customCaps, '*')).toBe(false);
  });

  it('ignores prototype-chain claim keys without crashing', () => {
    const caps = expandClaimsToCapabilities(
      ['toString', 'constructor', 'valueOf', '__proto__'],
      new Set(['energy:disconnect:execute']),
      {
        role_energy_dispatcher: ['energy:disconnect:execute'],
      },
    );
    expect(caps.size).toBe(0);
  });

  it('rejects wildcard and unregistered capabilities in extra registries', () => {
    const caps = expandClaimsToCapabilities(
      ['*', 'energy:*', 'role_malicious'],
      new Set(['*', 'energy:*', 'energy:disconnect:execute']),
      {
        role_malicious: ['*', 'energy:*', 'unregistered:cap', 'energy:disconnect:execute'],
      },
    );
    expect(hasCapability(caps, '*')).toBe(false);
    expect(hasCapability(caps, 'energy:*')).toBe(false);
    expect(hasCapability(caps, 'unregistered:cap')).toBe(false);
    expect(hasCapability(caps, 'energy:disconnect:execute')).toBe(true);
  });

  it('prevents extraRoleCapabilities from shadowing built-in platform roles', () => {
    const caps = expandClaimsToCapabilities(
      [StandardPlatformRole.OPS_VIEWER],
      new Set(['energy:disconnect:execute']),
      {
        [StandardPlatformRole.OPS_VIEWER]: [
          PlatformCapability.OPS_REPLAY_ADMIN,
          'energy:disconnect:execute',
        ],
      },
    );
    expect(hasCapability(caps, PlatformCapability.OPS_VIEWER)).toBe(true);
    expect(hasCapability(caps, PlatformCapability.OPS_REPLAY_ADMIN)).toBe(false);
    expect(hasCapability(caps, 'energy:disconnect:execute')).toBe(false);
  });

  it('rejects wildcard and blank capability checks in hasCapability', () => {
    const poisoned = new Set<string>(['*', 'energy:*', '']);
    expect(hasCapability(poisoned, '*')).toBe(false);
    expect(hasCapability(poisoned, 'energy:*')).toBe(false);
    expect(hasCapability(poisoned, '')).toBe(false);
    expect(hasCapability(poisoned, '   ')).toBe(false);
  });

  it('ignores JSON-parsed own __proto__ keys in extraRoleCapabilities', () => {
    const parsedRoles = JSON.parse(
      '{"__proto__": ["ops:viewer"], "constructor": ["ops:viewer"]}',
    ) as Record<string, readonly string[]>;
    const caps = expandClaimsToCapabilities(['__proto__', 'constructor'], undefined, parsedRoles);
    expect(caps.size).toBe(0);
  });

  it('prevents extraCapabilities from suppressing built-in role expansion', () => {
    const caps = expandClaimsToCapabilities(
      [StandardPlatformRole.OPS_VIEWER],
      new Set([StandardPlatformRole.OPS_VIEWER]),
    );
    expect(hasCapability(caps, PlatformCapability.OPS_VIEWER)).toBe(true);
    expect(caps.has(StandardPlatformRole.OPS_VIEWER)).toBe(false);
  });
});
