import {
  PlatformCapability,
  StandardPlatformRole,
  type PlatformCapabilityValue,
} from './enums';

const ROLE_TO_CAPABILITIES: ReadonlyMap<string, readonly PlatformCapabilityValue[]> = new Map([
  [StandardPlatformRole.OPS_VIEWER, [PlatformCapability.OPS_VIEWER]],
  [
    StandardPlatformRole.OPS_OPERATOR,
    [PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR],
  ],
  [
    StandardPlatformRole.OPS_REPLAY_ADMIN,
    [
      PlatformCapability.OPS_VIEWER,
      PlatformCapability.OPS_OPERATOR,
      PlatformCapability.OPS_REPLAY_ADMIN,
    ],
  ],
  [
    StandardPlatformRole.SECURITY_AUDITOR,
    [PlatformCapability.OPS_VIEWER, PlatformCapability.SECURITY_AUDITOR],
  ],
  [
    StandardPlatformRole.PII_VIEWER,
    [PlatformCapability.OPS_VIEWER, PlatformCapability.PII_VIEWER],
  ],
]);

const VALID_CAPABILITIES = new Set<string>(Object.values(PlatformCapability));

const FORBIDDEN_ROLE_KEYS: ReadonlySet<string> = new Set([
  '__proto__',
  'constructor',
  'prototype',
]);

function isValidCapabilityToken(value: string): boolean {
  return value.length > 0 && !value.includes('*');
}

export function expandClaimsToCapabilities(
  claims: readonly string[],
  extraCapabilities?: ReadonlySet<string>,
  extraRoleCapabilities?: Readonly<Record<string, readonly string[]>>,
): ReadonlySet<string> {
  const allowedCapabilities = new Set<string>(VALID_CAPABILITIES);
  if (extraCapabilities) {
    for (const rawCap of extraCapabilities) {
      const clean = rawCap.trim();
      if (isValidCapabilityToken(clean) && !ROLE_TO_CAPABILITIES.has(clean)) {
        allowedCapabilities.add(clean);
      }
    }
  }

  const expanded = new Set<string>();
  for (const raw of claims) {
    const token = raw.trim();
    if (!token) {
      continue;
    }
    if (isValidCapabilityToken(token) && allowedCapabilities.has(token)) {
      expanded.add(token);
      continue;
    }
    const roleCaps = ROLE_TO_CAPABILITIES.get(token);
    if (roleCaps) {
      for (const cap of roleCaps) {
        expanded.add(cap);
      }
      continue;
    }
    if (
      extraRoleCapabilities &&
      !FORBIDDEN_ROLE_KEYS.has(token) &&
      Object.prototype.hasOwnProperty.call(extraRoleCapabilities, token)
    ) {
      const extraCaps = extraRoleCapabilities[token];
      if (Array.isArray(extraCaps)) {
        for (const cap of extraCaps) {
          if (typeof cap !== 'string') {
            continue;
          }
          const clean = cap.trim();
          if (isValidCapabilityToken(clean) && allowedCapabilities.has(clean)) {
            expanded.add(clean);
          }
        }
      }
    }
  }
  return expanded;
}

export function hasCapability(
  granted: ReadonlySet<string>,
  required: PlatformCapabilityValue | (string & {}),
): boolean {
  const clean = required.trim();
  return isValidCapabilityToken(clean) && granted.has(clean);
}

export function canOperateCockpit(granted: ReadonlySet<string>): boolean {
  return (
    hasCapability(granted, PlatformCapability.OPS_OPERATOR) ||
    hasCapability(granted, PlatformCapability.OPS_REPLAY_ADMIN)
  );
}

export function canExecuteReplay(granted: ReadonlySet<string>): boolean {
  return hasCapability(granted, PlatformCapability.OPS_REPLAY_ADMIN);
}

export function canViewAuditLog(granted: ReadonlySet<string>): boolean {
  return hasCapability(granted, PlatformCapability.SECURITY_AUDITOR);
}

export function canViewUnmaskedPii(granted: ReadonlySet<string>): boolean {
  return hasCapability(granted, PlatformCapability.PII_VIEWER);
}
