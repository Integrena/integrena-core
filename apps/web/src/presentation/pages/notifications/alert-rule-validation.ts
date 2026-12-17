import {
  NotificationChannel,
  type NotificationChannelValue,
  type NotificationRouteItem,
  NotificationSeverity,
  type NotificationSeverityValue,
  type UpsertNotificationRouteCommand,
} from '../../../domain';
import { CHANNEL_VALUES, SECRET_URL_CHANNELS, SEVERITY_VALUES } from './notification-constants';

export { CHANNEL_VALUES, SECRET_URL_CHANNELS, SEVERITY_VALUES };

export interface AlertRuleDraft {
  readonly name: string;
  readonly eventType: string;
  readonly channel: NotificationChannelValue;
  readonly severity: NotificationSeverityValue;
  readonly audiences: string;
  readonly endpointUrl: string;
  readonly secretRef: string;
  readonly cooldown: string;
  readonly nonSuppressible: boolean;
  readonly enabled: boolean;
  readonly smtpHost: string;
  readonly smtpPort: string;
  readonly smtpFromAddress: string;
  readonly smtpToAddresses: string;
  readonly smtpUsername: string;
  readonly smtpUseTls: boolean;
}

export function createInitialAlertRuleDraft(editingRoute: NotificationRouteItem | null): AlertRuleDraft {
  if (!editingRoute) {
    return {
      name: '',
      eventType: 'energy.outage.escalated',
      channel: NotificationChannel.IN_APP,
      severity: NotificationSeverity.HIGH,
      audiences: '*',
      endpointUrl: '',
      secretRef: '',
      cooldown: '900',
      nonSuppressible: false,
      enabled: true,
      smtpHost: '',
      smtpPort: '587',
      smtpFromAddress: 'alerts@localhost',
      smtpToAddresses: '',
      smtpUsername: '',
      smtpUseTls: true,
    };
  }
  const cfg = editingRoute.channelConfig;
  return {
    name: editingRoute.name,
    eventType: editingRoute.eventType,
    channel: editingRoute.channel,
    severity: editingRoute.minSeverity,
    audiences: editingRoute.targetAudiences.join(', '),
    endpointUrl: editingRoute.endpointUrl ?? '',
    secretRef: editingRoute.secretRef ?? '',
    cooldown: String(editingRoute.cooldownSeconds),
    nonSuppressible: editingRoute.nonSuppressible,
    enabled: editingRoute.enabled,
    smtpHost: typeof cfg.smtp_host === 'string' ? cfg.smtp_host : '',
    smtpPort: typeof cfg.smtp_port === 'number' ? String(cfg.smtp_port) : '587',
    smtpFromAddress:
      typeof cfg.from_address === 'string' ? cfg.from_address : 'alerts@localhost',
    smtpToAddresses: Array.isArray(cfg.to_addresses)
      ? cfg.to_addresses.filter((v): v is string => typeof v === 'string').join(', ')
      : '',
    smtpUsername: typeof cfg.smtp_username === 'string' ? cfg.smtp_username : '',
    smtpUseTls: typeof cfg.use_tls === 'boolean' ? cfg.use_tls : true,
  };
}

function parseStrictNonNegativeInt(raw: string): number {
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return Number.NaN;
  return Number(trimmed);
}

export function validateAndBuildRouteCommand(
  draft: AlertRuleDraft,
  editingRoute: NotificationRouteItem | null,
): { readonly ok: true; readonly command: UpsertNotificationRouteCommand } | { readonly ok: false; readonly error: string } {
  const trimmedName = draft.name.trim();
  const trimmedEvent = draft.eventType.trim();
  if (!trimmedName || !trimmedEvent) {
    return { ok: false, error: 'Rule Name and Event Type are required.' };
  }

  const parsedCooldown = parseStrictNonNegativeInt(draft.cooldown);
  if (Number.isNaN(parsedCooldown) || parsedCooldown < 0 || parsedCooldown > 86_400) {
    return { ok: false, error: 'Cooldown must be a whole number between 0 and 86400 seconds.' };
  }

  const isSecretUrlChannel = SECRET_URL_CHANNELS.includes(draft.channel);
  const channelSupportsSecret =
    isSecretUrlChannel ||
    draft.channel === NotificationChannel.WEBHOOK ||
    draft.channel === NotificationChannel.EMAIL;
  const trimmedSecretRef = channelSupportsSecret ? draft.secretRef.trim() : '';
  const trimmedEndpoint = draft.endpointUrl.trim();
  let channelConfig: Record<string, unknown> =
    editingRoute && editingRoute.channel === draft.channel ? { ...editingRoute.channelConfig } : {};

  if (isSecretUrlChannel && !trimmedSecretRef) {
    return {
      ok: false,
      error: `${draft.channel} requires a mounted secret_store key in Secret Reference.`,
    };
  }

  if (draft.channel === NotificationChannel.WEBHOOK) {
    if (!trimmedEndpoint || !trimmedSecretRef) {
      return {
        ok: false,
        error:
          'WEBHOOK rules require both a target HTTPS Endpoint URL and an HMAC Secret Reference.',
      };
    }
    try {
      const parsedUrl = new URL(trimmedEndpoint);
      if (parsedUrl.protocol !== 'https:') {
        return { ok: false, error: 'WEBHOOK Endpoint URL must use the https:// scheme.' };
      }
    } catch {
      return { ok: false, error: 'Enter a valid https:// Webhook Endpoint URL.' };
    }
  }

  if (draft.channel === NotificationChannel.EMAIL) {
    const cleanedHost = draft.smtpHost.trim();
    const parsedPort = parseStrictNonNegativeInt(draft.smtpPort);
    const recipients = draft.smtpToAddresses
      .split(',')
      .map((addr) => addr.trim())
      .filter((addr) => addr.length > 0);
    if (!cleanedHost) {
      return { ok: false, error: 'EMAIL rules require an SMTP Host (e.g., smtp.example.internal).' };
    }
    if (Number.isNaN(parsedPort) || parsedPort < 1 || parsedPort > 65535) {
      return { ok: false, error: 'SMTP Port must be a whole number between 1 and 65535.' };
    }
    if (recipients.length === 0) {
      return { ok: false, error: 'EMAIL rules require at least one recipient email address.' };
    }
    channelConfig = {
      smtp_host: cleanedHost,
      smtp_port: parsedPort,
      from_address: draft.smtpFromAddress.trim() || 'alerts@localhost',
      to_addresses: recipients,
      use_tls: draft.smtpUseTls,
      ...(draft.smtpUsername.trim() ? { smtp_username: draft.smtpUsername.trim() } : {}),
    };
  }

  const audiences = draft.audiences
    .split(',')
    .map((item) => item.trim())
    .filter((item) => item.length > 0);

  return {
    ok: true,
    command: {
      routeId: editingRoute?.id,
      name: trimmedName,
      eventType: trimmedEvent,
      channel: draft.channel,
      minSeverity: draft.severity,
      targetAudiences: audiences.length > 0 ? audiences : ['*'],
      endpointUrl: draft.channel === NotificationChannel.WEBHOOK ? trimmedEndpoint || null : null,
      secretRef: trimmedSecretRef || null,
      channelConfig,
      cooldownSeconds: parsedCooldown,
      nonSuppressible: draft.nonSuppressible,
      enabled: draft.enabled,
    },
  };
}
