import { z } from 'zod';
import {
  AlertCategory,
  NotificationChannel,
  NotificationDeliveryStatus,
  NotificationSeverity,
} from '../../../domain';

const NotificationChannelSchema = z.enum([
  NotificationChannel.IN_APP,
  NotificationChannel.EMAIL,
  NotificationChannel.WEBHOOK,
  NotificationChannel.SLACK,
  NotificationChannel.TEAMS,
  NotificationChannel.PAGERDUTY,
  NotificationChannel.LOCAL_SINK,
]);

const NotificationSeveritySchema = z.enum([
  NotificationSeverity.INFO,
  NotificationSeverity.WARNING,
  NotificationSeverity.HIGH,
  NotificationSeverity.CRITICAL,
]);

const AlertCategorySchema = z.enum([
  AlertCategory.OUTAGE,
  AlertCategory.DATA_QUALITY,
  AlertCategory.SYNC,
  AlertCategory.REPLAY,
  AlertCategory.SECURITY,
  AlertCategory.SYSTEM,
]);

const NotificationDeliveryStatusSchema = z.enum([
  NotificationDeliveryStatus.PENDING,
  NotificationDeliveryStatus.DELIVERED,
  NotificationDeliveryStatus.FAILED,
]);

export const NotificationInboxListWireSchema = z.object({
  items: z.array(
    z.object({
      id: z.string(),
      event_type: z.string(),
      category: AlertCategorySchema,
      severity: NotificationSeveritySchema,
      title: z.string(),
      body: z.string(),
      dedup_key: z.string(),
      source_service: z.string(),
      correlation_id: z.string().nullable(),
      deep_link_path: z.string().nullable(),
      suppressed_count: z.number(),
      created_at: z.string(),
      is_read: z.boolean(),
      read_at: z.string().nullable(),
      acknowledged_at: z.string().nullable(),
    }),
  ),
  total: z.number(),
  unread_count: z.number(),
});

export const NotificationUnreadCountWireSchema = z.object({
  unread_count: z.number(),
});

export const NotificationDeliveryListWireSchema = z.object({
  items: z.array(
    z.object({
      id: z.string(),
      notification_id: z.string(),
      route_id: z.string().nullable(),
      route_name: z.string(),
      channel: NotificationChannelSchema,
      status: NotificationDeliveryStatusSchema,
      attempt_count: z.number(),
      http_status: z.number().nullable(),
      error_code: z.string().nullable(),
      error_message: z.string().nullable(),
      external_message_id: z.string().nullable(),
      last_attempt_at: z.string().nullable(),
      delivered_at: z.string().nullable(),
      created_at: z.string(),
    }),
  ),
  total: z.number(),
});

export const NotificationRouteWireSchema = z.object({
  id: z.string(),
  name: z.string(),
  event_type: z.string(),
  channel: NotificationChannelSchema,
  min_severity: NotificationSeveritySchema,
  target_audiences: z.array(z.string()),
  endpoint_url: z.string().nullable(),
  secret_ref: z.string().nullable(),
  has_secret_ref: z.boolean(),
  channel_config: z.record(z.string(), z.unknown()),
  cooldown_seconds: z.number(),
  non_suppressible: z.boolean(),
  enabled: z.boolean(),
  created_at: z.string().nullable(),
  updated_at: z.string().nullable(),
});

export const NotificationRouteListWireSchema = z.object({
  items: z.array(NotificationRouteWireSchema),
});

export const RetryNotificationDeliveryWireSchema = z.object({
  delivery_id: z.string(),
  workflow_id: z.string(),
  audit_log_id: z.string(),
});

export const SendTestNotificationWireSchema = z.object({
  workflow_id: z.string(),
  audit_log_id: z.string(),
});

export const NotificationPreferenceWireSchema = z.object({
  event_type: z.string(),
  channel: NotificationChannelSchema,
  enabled: z.boolean(),
  updated_at: z.string().nullable(),
});

export const NotificationPreferenceListWireSchema = z.object({
  items: z.array(NotificationPreferenceWireSchema),
});
