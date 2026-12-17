import {
  AlertCategory,
  type AlertCategoryValue,
  NotificationChannel,
  type NotificationChannelValue,
  NotificationDeliveryStatus,
  type NotificationDeliveryStatusValue,
  NotificationSeverity,
  type NotificationSeverityValue,
} from '../../../domain';

export const ALL_NOTIFICATION_FILTER = '__all__';

export const SEVERITY_VALUES: readonly NotificationSeverityValue[] = [
  NotificationSeverity.INFO,
  NotificationSeverity.WARNING,
  NotificationSeverity.HIGH,
  NotificationSeverity.CRITICAL,
];

export const CATEGORY_VALUES: readonly AlertCategoryValue[] = [
  AlertCategory.OUTAGE,
  AlertCategory.DATA_QUALITY,
  AlertCategory.SYNC,
  AlertCategory.REPLAY,
  AlertCategory.SECURITY,
  AlertCategory.SYSTEM,
];

export const DELIVERY_STATUS_VALUES: readonly NotificationDeliveryStatusValue[] = [
  NotificationDeliveryStatus.PENDING,
  NotificationDeliveryStatus.DELIVERED,
  NotificationDeliveryStatus.FAILED,
];

export const CHANNEL_VALUES: readonly NotificationChannelValue[] = [
  NotificationChannel.IN_APP,
  NotificationChannel.LOCAL_SINK,
  NotificationChannel.EMAIL,
  NotificationChannel.WEBHOOK,
  NotificationChannel.SLACK,
  NotificationChannel.TEAMS,
  NotificationChannel.PAGERDUTY,
];

export const SECRET_URL_CHANNELS: readonly NotificationChannelValue[] = [
  NotificationChannel.SLACK,
  NotificationChannel.TEAMS,
  NotificationChannel.PAGERDUTY,
];

export const PREFERENCE_CHANNELS: readonly NotificationChannelValue[] = [
  NotificationChannel.IN_APP,
  NotificationChannel.EMAIL,
];

export const DEFAULT_EVENT_TYPES: readonly string[] = [
  'energy.outage.escalated',
  'energy.quarantine.threshold_breached',
  'energy.sync.failed',
  'energy.replay.completed',
];

export const ALERT_RULE_CHANNEL_OPTIONS: readonly {
  readonly value: NotificationChannelValue;
  readonly label: string;
}[] = [
  { value: NotificationChannel.IN_APP, label: 'IN_APP (Inbox)' },
  { value: NotificationChannel.LOCAL_SINK, label: 'LOCAL_SINK (Dev Log)' },
  { value: NotificationChannel.EMAIL, label: 'EMAIL (SMTP)' },
  { value: NotificationChannel.WEBHOOK, label: 'WEBHOOK (HMAC Signed)' },
  { value: NotificationChannel.SLACK, label: 'SLACK (secret_ref)' },
  { value: NotificationChannel.TEAMS, label: 'TEAMS (secret_ref)' },
  { value: NotificationChannel.PAGERDUTY, label: 'PAGERDUTY (secret_ref)' },
];
