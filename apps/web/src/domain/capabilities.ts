import {
  StandardUtilityRole,
  UtilityCapability,
  type UtilityCapabilityValue,
} from './enums';

const ROLE_TO_CAPABILITIES: ReadonlyMap<string, readonly UtilityCapabilityValue[]> = new Map([
  [StandardUtilityRole.OPS_VIEWER, [UtilityCapability.OPS_VIEWER]],
  [
    StandardUtilityRole.OPS_OPERATOR,
    [UtilityCapability.OPS_VIEWER, UtilityCapability.OPS_OPERATOR],
  ],
  [
    StandardUtilityRole.OPS_REPLAY_ADMIN,
    [
      UtilityCapability.OPS_VIEWER,
      UtilityCapability.OPS_OPERATOR,
      UtilityCapability.OPS_REPLAY_ADMIN,
    ],
  ],
  [
    StandardUtilityRole.SECURITY_AUDITOR,
    [UtilityCapability.OPS_VIEWER, UtilityCapability.SECURITY_AUDITOR],
  ],
  [
    StandardUtilityRole.PII_VIEWER,
    [UtilityCapability.OPS_VIEWER, UtilityCapability.PII_VIEWER],
  ],
]);

const VALID_CAPABILITIES = new Set<string>(Object.values(UtilityCapability));

export function expandUtilityClaimsToCapabilities(
  claims: readonly string[],
): ReadonlySet<string> {
  const expanded = new Set<string>();
  for (const raw of claims) {
    const token = raw.trim();
    if (!token) {
      continue;
    }
    if (VALID_CAPABILITIES.has(token)) {
      expanded.add(token);
      continue;
    }
    const roleCaps = ROLE_TO_CAPABILITIES.get(token);
    if (roleCaps) {
      for (const cap of roleCaps) {
        expanded.add(cap);
      }
    }
  }
  return expanded;
}

export function hasCapability(
  granted: ReadonlySet<string>,
  required: UtilityCapabilityValue,
): boolean {
  return granted.has(required);
}

export function canOperateCockpit(granted: ReadonlySet<string>): boolean {
  return (
    hasCapability(granted, UtilityCapability.OPS_OPERATOR) ||
    hasCapability(granted, UtilityCapability.OPS_REPLAY_ADMIN)
  );
}

export function canExecuteReplay(granted: ReadonlySet<string>): boolean {
  return hasCapability(granted, UtilityCapability.OPS_REPLAY_ADMIN);
}

export function canViewAuditLog(granted: ReadonlySet<string>): boolean {
  return hasCapability(granted, UtilityCapability.SECURITY_AUDITOR);
}

export function canViewUnmaskedPii(granted: ReadonlySet<string>): boolean {
  return hasCapability(granted, UtilityCapability.PII_VIEWER);
}
