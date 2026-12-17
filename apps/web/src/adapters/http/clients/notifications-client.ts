import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  NotificationChannelValue,
  NotificationDeliveriesPage,
  NotificationInboxPage,
  NotificationPreferenceItem,
  NotificationRouteItem,
  NotificationSeverityValue,
  RetryNotificationDeliveryResult,
  SendTestNotificationResult,
  UpsertNotificationRouteCommand,
} from '../../../domain';
import type { ListNotificationDeliveriesParams, ListNotificationInboxParams } from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import {
  NotificationDeliveryListWireSchema,
  NotificationInboxListWireSchema,
  NotificationPreferenceListWireSchema,
  NotificationPreferenceWireSchema,
  NotificationRouteListWireSchema,
  NotificationRouteWireSchema,
  NotificationUnreadCountWireSchema,
  RetryNotificationDeliveryWireSchema,
  SendTestNotificationWireSchema,
} from '../schemas';
import { mapVoidResult } from './mappers';

function mapNotificationRoute(
  r: ReturnType<typeof NotificationRouteWireSchema.parse>,
): NotificationRouteItem {
  return {
    id: r.id,
    name: r.name,
    eventType: r.event_type,
    channel: r.channel,
    minSeverity: r.min_severity,
    targetAudiences: r.target_audiences,
    endpointUrl: r.endpoint_url,
    secretRef: r.secret_ref,
    hasSecretRef: r.has_secret_ref,
    channelConfig: r.channel_config,
    cooldownSeconds: r.cooldown_seconds,
    nonSuppressible: r.non_suppressible,
    enabled: r.enabled,
    createdAt: r.created_at,
    updatedAt: r.updated_at,
  };
}

export class NotificationsHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async listNotificationInbox(
    params?: ListNotificationInboxParams,
    signal?: AbortSignal,
  ): Promise<Result<NotificationInboxPage, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/notifications/inbox', {
      signal,
      params: {
        severity: params?.severity,
        category: params?.category,
        unread_only: params?.unreadOnly,
        search: params?.search,
        limit: params?.limit,
        offset: params?.offset,
      },
    });
    return parseAndMapResult(
      raw,
      NotificationInboxListWireSchema,
      (w) => ({
        items: w.items.map((item) => ({
          id: item.id,
          eventType: item.event_type,
          category: item.category,
          severity: item.severity,
          title: item.title,
          body: item.body,
          dedupKey: item.dedup_key,
          sourceService: item.source_service,
          correlationId: item.correlation_id,
          deepLinkPath: item.deep_link_path,
          suppressedCount: item.suppressed_count,
          createdAt: item.created_at,
          isRead: item.is_read,
          readAt: item.read_at,
          acknowledgedAt: item.acknowledged_at,
        })),
        total: w.total,
        unreadCount: w.unread_count,
      }),
      'GET /api/v1/notifications/inbox',
      this.logger,
    );
  }

  public async getNotificationUnreadCount(
    signal?: AbortSignal,
  ): Promise<Result<number, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/notifications/unread-count', { signal });
    return parseAndMapResult(
      raw,
      NotificationUnreadCountWireSchema,
      (w) => w.unread_count,
      'GET /api/v1/notifications/unread-count',
      this.logger,
    );
  }

  public async markNotificationRead(notificationId: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/notifications/${encodeURIComponent(notificationId)}/read`,
      {},
    );
    return mapVoidResult(raw);
  }

  public async markAllNotificationsRead(): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/notifications/read-all', {});
    return mapVoidResult(raw);
  }

  public async acknowledgeNotification(notificationId: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/notifications/${encodeURIComponent(notificationId)}/acknowledge`,
      {},
    );
    return mapVoidResult(raw);
  }

  public async listNotificationDeliveries(
    params?: ListNotificationDeliveriesParams,
    signal?: AbortSignal,
  ): Promise<Result<NotificationDeliveriesPage, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/notifications/deliveries', {
      signal,
      params: {
        status: params?.status,
        channel: params?.channel,
        notification_id: params?.notificationId,
        limit: params?.limit,
        offset: params?.offset,
      },
    });
    return parseAndMapResult(
      raw,
      NotificationDeliveryListWireSchema,
      (w) => ({
        items: w.items.map((d) => ({
          id: d.id,
          notificationId: d.notification_id,
          routeId: d.route_id,
          routeName: d.route_name,
          channel: d.channel,
          status: d.status,
          attemptCount: d.attempt_count,
          httpStatus: d.http_status,
          errorCode: d.error_code,
          errorMessage: d.error_message,
          externalMessageId: d.external_message_id,
          lastAttemptAt: d.last_attempt_at,
          deliveredAt: d.delivered_at,
          createdAt: d.created_at,
        })),
        total: w.total,
      }),
      'GET /api/v1/notifications/deliveries',
      this.logger,
    );
  }

  public async retryNotificationDelivery(
    deliveryId: string,
    reason: string,
  ): Promise<Result<RetryNotificationDeliveryResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/notifications/deliveries/${encodeURIComponent(deliveryId)}/retry`,
      { reason },
    );
    return parseAndMapResult(
      raw,
      RetryNotificationDeliveryWireSchema,
      (w) => ({
        deliveryId: w.delivery_id,
        workflowId: w.workflow_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/notifications/deliveries/{delivery_id}/retry',
      this.logger,
      202,
    );
  }

  public async listNotificationRoutes(
    signal?: AbortSignal,
  ): Promise<Result<readonly NotificationRouteItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/notifications/routes', { signal });
    return parseAndMapResult(
      raw,
      NotificationRouteListWireSchema,
      (w) => w.items.map((r) => mapNotificationRoute(r)),
      'GET /api/v1/notifications/routes',
      this.logger,
    );
  }

  public async upsertNotificationRoute(
    command: UpsertNotificationRouteCommand,
  ): Promise<Result<NotificationRouteItem, ApiProblem>> {
    const payload = {
      name: command.name,
      event_type: command.eventType,
      channel: command.channel,
      min_severity: command.minSeverity,
      target_audiences: command.targetAudiences ? [...command.targetAudiences] : ['*'],
      endpoint_url: command.endpointUrl ?? null,
      secret_ref: command.secretRef ?? null,
      channel_config: command.channelConfig ?? {},
      cooldown_seconds: command.cooldownSeconds ?? 900,
      non_suppressible: command.nonSuppressible ?? false,
      enabled: command.enabled ?? true,
    };
    const raw = command.routeId
      ? await this.http.put<unknown>(
          `/api/v1/notifications/routes/${encodeURIComponent(command.routeId)}`,
          payload,
        )
      : await this.http.post<unknown>('/api/v1/notifications/routes', payload);
    return parseAndMapResult(
      raw,
      NotificationRouteWireSchema,
      (r) => mapNotificationRoute(r),
      command.routeId
        ? 'PUT /api/v1/notifications/routes/{route_id}'
        : 'POST /api/v1/notifications/routes',
      this.logger,
      command.routeId ? 200 : 201,
    );
  }

  public async deleteNotificationRoute(routeId: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/notifications/routes/${encodeURIComponent(routeId)}`,
    );
    return mapVoidResult(raw);
  }

  public async sendTestNotification(input: {
    readonly eventType: string;
    readonly severity: NotificationSeverityValue;
    readonly title: string;
    readonly summary: string;
  }): Promise<Result<SendTestNotificationResult, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/notifications/test', {
      event_type: input.eventType,
      severity: input.severity,
      title: input.title,
      summary: input.summary,
    });
    return parseAndMapResult(
      raw,
      SendTestNotificationWireSchema,
      (w) => ({
        workflowId: w.workflow_id,
        auditLogId: w.audit_log_id,
      }),
      'POST /api/v1/notifications/test',
      this.logger,
      202,
    );
  }

  public async listNotificationPreferences(
    signal?: AbortSignal,
  ): Promise<Result<readonly NotificationPreferenceItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/notifications/preferences', { signal });
    return parseAndMapResult(
      raw,
      NotificationPreferenceListWireSchema,
      (w) =>
        w.items.map((p) => ({
          eventType: p.event_type,
          channel: p.channel,
          enabled: p.enabled,
          updatedAt: p.updated_at,
        })),
      'GET /api/v1/notifications/preferences',
      this.logger,
    );
  }

  public async updateNotificationPreference(input: {
    readonly eventType: string;
    readonly channel: NotificationChannelValue;
    readonly enabled: boolean;
  }): Promise<Result<NotificationPreferenceItem, ApiProblem>> {
    const raw = await this.http.put<unknown>('/api/v1/notifications/preferences', {
      event_type: input.eventType,
      channel: input.channel,
      enabled: input.enabled,
    });
    return parseAndMapResult(
      raw,
      NotificationPreferenceWireSchema,
      (p) => ({
        eventType: p.event_type,
        channel: p.channel,
        enabled: p.enabled,
        updatedAt: p.updated_at,
      }),
      'PUT /api/v1/notifications/preferences',
      this.logger,
    );
  }
}
