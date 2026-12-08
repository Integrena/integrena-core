import { describe, expect, it } from 'vitest';
import {
  canExecuteSurgicalReplay,
  canOperateCockpit,
  canViewAuditLog,
  expandUtilityClaimsToCapabilities,
  hasCapability,
  StandardUtilityRole,
  UtilityCapability,
} from '../domain';

describe('UtilityCapability guards', () => {
  it('grants viewer capability explicitly without elevating replay privileges', () => {
    const viewer = new Set<string>([UtilityCapability.OPS_VIEWER]);
    expect(hasCapability(viewer, UtilityCapability.OPS_VIEWER)).toBe(true);
    expect(canOperateCockpit(viewer)).toBe(false);
    expect(canExecuteSurgicalReplay(viewer)).toBe(false);
    expect(canViewAuditLog(viewer)).toBe(false);
  });

  it('allows ops_operator to reprocess quarantine without surgical replay admin', () => {
    const operator = new Set<string>([UtilityCapability.OPS_OPERATOR]);
    expect(canOperateCockpit(operator)).toBe(true);
    expect(canExecuteSurgicalReplay(operator)).toBe(false);
  });

  it('allows ops_replay_admin to operate cockpit and execute surgical replays', () => {
    const admin = new Set<string>([UtilityCapability.OPS_REPLAY_ADMIN]);
    expect(canOperateCockpit(admin)).toBe(true);
    expect(canExecuteSurgicalReplay(admin)).toBe(true);
    expect(canViewAuditLog(admin)).toBe(false);
  });

  it('restricts audit log viewing to security_auditor capability', () => {
    const auditor = new Set<string>([UtilityCapability.SECURITY_AUDITOR]);
    expect(canViewAuditLog(auditor)).toBe(true);
    expect(canOperateCockpit(auditor)).toBe(false);
  });

  it('rejects ungranted wildcard claims (fail-closed)', () => {
    const wildcard = new Set<string>(['*']);
    expect(canOperateCockpit(wildcard)).toBe(false);
    expect(canExecuteSurgicalReplay(wildcard)).toBe(false);
    expect(canViewAuditLog(wildcard)).toBe(false);
  });

  it('expands StandardUtilityRole IDs into exact UtilityCapability sets', () => {
    const fromReplayAdmin = expandUtilityClaimsToCapabilities([
      StandardUtilityRole.OPS_REPLAY_ADMIN,
    ]);
    expect(hasCapability(fromReplayAdmin, UtilityCapability.OPS_VIEWER)).toBe(true);
    expect(hasCapability(fromReplayAdmin, UtilityCapability.OPS_OPERATOR)).toBe(true);
    expect(hasCapability(fromReplayAdmin, UtilityCapability.OPS_REPLAY_ADMIN)).toBe(true);
    expect(hasCapability(fromReplayAdmin, UtilityCapability.SECURITY_AUDITOR)).toBe(false);

    const fromAuditor = expandUtilityClaimsToCapabilities([StandardUtilityRole.SECURITY_AUDITOR]);
    expect(hasCapability(fromAuditor, UtilityCapability.SECURITY_AUDITOR)).toBe(true);
    expect(canOperateCockpit(fromAuditor)).toBe(false);
  });
});
