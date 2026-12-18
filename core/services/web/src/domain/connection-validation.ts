import {
  authTypeRequiresSecretRef,
  ConnectionAuthType,
  type ConnectionAuthTypeValue,
  type ConnectionProtocolValue,
  getProtocolEndpointMeta,
} from './enums';

export interface ValidateConnectionSpecInput {
  readonly protocol: ConnectionProtocolValue;
  readonly name: string;
  readonly slug?: string;
  readonly requireSlug?: boolean;
  readonly endpointUrl: string;
  readonly authType: ConnectionAuthTypeValue;
  readonly secretRef: string;
  readonly mtlsCertPath: string;
}

/**
 * Pure domain validator shared between CreateConnectionPage and ConnectionSettingsTab
 * so required credential and endpoint invariants cannot diverge.
 */
export function validateConnectionSpecFields(input: ValidateConnectionSpecInput): string | null {
  const endpointLabel = getProtocolEndpointMeta(input.protocol).label.toLowerCase();
  if (input.requireSlug) {
    if (!(input.slug?.trim() ?? '') || !input.name.trim() || !input.endpointUrl.trim()) {
      return `Connection name, slug, and ${endpointLabel} are required.`;
    }
  } else if (!input.name.trim() || !input.endpointUrl.trim()) {
    return `Connection name and ${endpointLabel} are required.`;
  }
  if (authTypeRequiresSecretRef(input.authType) && !input.secretRef.trim()) {
    return `Auth type ${input.authType} requires a logical secret_ref key.`;
  }
  if (input.authType === ConnectionAuthType.MTLS && !input.mtlsCertPath.trim()) {
    return 'Auth type MTLS requires a relative mTLS certificate path.';
  }
  return null;
}
