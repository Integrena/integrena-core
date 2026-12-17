import { type ApiProblem, ok, type Result } from '@integrena/ui/network';
import type {
  NotificationChannelValue,
  NotificationDeliveriesPage,
  NotificationDeliveryItem,
  NotificationInboxItem,
  NotificationInboxPage,
  NotificationPreferenceItem,
  NotificationRouteItem,
  NotificationSeverityValue,
  RetryNotificationDeliveryResult,
  SendTestNotificationResult,
  UpsertNotificationRouteCommand,
} from '../../domain';
import type { ListNotificationDeliveriesParams, ListNotificationInboxParams } from '../../ports';
import type { InMemoryRepoContext } from './context';

export class InMemoryNotificationsStore {
  private readonly ctx: InMemoryRepoContext;

  private inboxData: NotificationInboxItem[] = [
    {
      id: 'ntf_local_outage_001',
      eventType: 'energy.outage.escalated',
      category: 'OUTAGE',
      severity: 'CRITICAL',
      title: '[CRITICAL] Feeder FDR-NORTH-12 Outage Escalated to OMS',
      body: 'Transformer TX-401 exceeded feeder outage threshold.',
      dedupKey: 'outage:FDR-NORTH-12',
      sourceService: 'energy.OutageEscalationSweepWorkflow',
      correlationId: 'outage-esc:FDR-NORTH-12',
      deepLinkPath: '/explorer?entityKey=meter_events&q=FDR-NORTH-12',
      suppressedCount: 42,
      createdAt: '2026-12-11T06:36:00Z',
      isRead: false,
      readAt: null,
      acknowledgedAt: null,
    },
  ];

  private notificationDeliveriesData: NotificationDeliveryItem[] = [
    {
      id: 'ndl_local_outage_wh_fail',
      notificationId: 'ntf_local_outage_001',
      routeId: null,
      routeName: 'PagerDuty On-Call Dispatch',
      channel: 'PAGERDUTY',
      status: 'FAILED',
      attemptCount: 3,
      httpStatus: 503,
      errorCode: 'PAGERDUTY_HTTP_503',
      errorMessage: 'PagerDuty endpoint returned HTTP 503.',
      externalMessageId: null,
      lastAttemptAt: '2026-12-11T06:38:00Z',
      deliveredAt: null,
      createdAt: '2026-12-11T06:36:00Z',
    },
  ];

  private notificationRoutesData: NotificationRouteItem[] = [
    {
      id: 'nrt_local_outage_inapp',
      name: 'Outage Escalations (In-App)',
      eventType: 'energy.outage.escalated',
      channel: 'IN_APP',
      minSeverity: 'HIGH',
      targetAudiences: ['*'],
      endpointUrl: null,
      secretRef: null,
      hasSecretRef: false,
      channelConfig: {},
      cooldownSeconds: 300,
      nonSuppressible: true,
      enabled: true,
      createdAt: '2026-12-01T00:00:00Z',
      updatedAt: '2026-12-01T00:00:00Z',
    },
  ];

  private notificationPrefsData: NotificationPreferenceItem[] = [
    {
      eventType: 'energy.replay.completed',
      channel: 'IN_APP',
      enabled: true,
      updatedAt: '2026-12-01T00:00:00Z',
    },
  ];

  constructor(ctx: InMemoryRepoContext) {
    this.ctx = ctx;
  }

  public async listNotificationInbox(
    params?: ListNotificationInboxParams,
  ): Promise<Result<NotificationInboxPage, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<NotificationInboxPage>();
    if (forced) return forced;
    const unread = this.inboxData.filter((n) => !n.isRead).length;
    let items = [...this.inboxData];
    if (params?.severity) items = items.filter((n) => n.severity === params.severity);
    if (params?.category) items = items.filter((n) => n.category === params.category);
    if (params?.unreadOnly) items = items.filter((n) => !n.isRead);
    if (params?.search?.trim()) {
      const q = params.search.trim().toLowerCase();
      items = items.filter(
        (n) =>
          n.title.toLowerCase().includes(q) ||
          n.body.toLowerCase().includes(q) ||
          n.eventType.toLowerCase().includes(q),
      );
    }
    const total = items.length;
    const offset = params?.offset ?? 0;
    const limit = params?.limit ?? 50;
    return ok({ items: items.slice(offset, offset + limit), total, unreadCount: unread });
  }

  public async getNotificationUnreadCount(): Promise<Result<number, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<number>();
    if (forced) return forced;
    return ok(this.inboxData.filter((n) => !n.isRead).length);
  }

  public async markNotificationRead(notificationId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<void>();
    if (forced) return forced;
    this.inboxData = this.inboxData.map((n) =>
      n.id === notificationId ? { ...n, isRead: true, readAt: '2026-12-11T07:00:00Z' } : n,
    );
    return ok(undefined);
  }

  public async markAllNotificationsRead(): Promise<Result<void, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<void>();
    if (forced) return forced;
    this.inboxData = this.inboxData.map((n) => ({
      ...n,
      isRead: true,
      readAt: n.readAt ?? '2026-12-11T07:00:00Z',
    }));
    return ok(undefined);
  }

  public async acknowledgeNotification(notificationId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<void>();
    if (forced) return forced;
    this.inboxData = this.inboxData.map((n) =>
      n.id === notificationId
        ? {
            ...n,
            isRead: true,
            readAt: n.readAt ?? '2026-12-11T07:00:00Z',
            acknowledgedAt: '2026-12-11T07:00:00Z',
          }
        : n,
    );
    return ok(undefined);
  }

  public async listNotificationDeliveries(
    params?: ListNotificationDeliveriesParams,
  ): Promise<Result<NotificationDeliveriesPage, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<NotificationDeliveriesPage>();
    if (forced) return forced;
    let items = [...this.notificationDeliveriesData];
    if (params?.status) items = items.filter((d) => d.status === params.status);
    if (params?.channel) items = items.filter((d) => d.channel === params.channel);
    if (params?.notificationId) {
      items = items.filter((d) => d.notificationId === params.notificationId);
    }
    const total = items.length;
    const offset = params?.offset ?? 0;
    const limit = params?.limit ?? 50;
    return ok({ items: items.slice(offset, offset + limit), total });
  }

  public async retryNotificationDelivery(
    deliveryId: string,
  ): Promise<Result<RetryNotificationDeliveryResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<RetryNotificationDeliveryResult>();
    if (forced) return forced;
    return ok({
      deliveryId,
      workflowId: `ntf-retry-${deliveryId}`,
      auditLogId: 'ig_aud_ntf_retry',
    });
  }

  public async listNotificationRoutes(): Promise<
    Result<readonly NotificationRouteItem[], ApiProblem>
  > {
    const forced = this.ctx.consumeForcedError<readonly NotificationRouteItem[]>();
    if (forced) return forced;
    return ok([...this.notificationRoutesData]);
  }

  public async upsertNotificationRoute(
    command: UpsertNotificationRouteCommand,
  ): Promise<Result<NotificationRouteItem, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<NotificationRouteItem>();
    if (forced) return forced;
    const existing = command.routeId
      ? this.notificationRoutesData.find((r) => r.id === command.routeId)
      : undefined;
    const item: NotificationRouteItem = {
      id: command.routeId ?? `nrt_test_${this.notificationRoutesData.length + 1}`,
      name: command.name,
      eventType: command.eventType,
      channel: command.channel,
      minSeverity: command.minSeverity,
      targetAudiences: command.targetAudiences ?? ['*'],
      endpointUrl: command.endpointUrl ?? null,
      secretRef: command.secretRef ?? null,
      hasSecretRef: Boolean(command.secretRef),
      channelConfig: command.channelConfig ?? {},
      cooldownSeconds: command.cooldownSeconds ?? 900,
      nonSuppressible: command.nonSuppressible ?? false,
      enabled: command.enabled ?? true,
      createdAt: existing?.createdAt ?? '2026-12-11T07:00:00Z',
      updatedAt: '2026-12-11T07:00:00Z',
    };
    this.notificationRoutesData = [
      ...this.notificationRoutesData.filter((r) => r.id !== item.id),
      item,
    ];
    return ok(item);
  }

  public async deleteNotificationRoute(routeId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<void>();
    if (forced) return forced;
    this.notificationRoutesData = this.notificationRoutesData.filter((r) => r.id !== routeId);
    return ok(undefined);
  }

  public async sendTestNotification(input: {
    readonly eventType: string;
    readonly severity: NotificationSeverityValue;
    readonly title: string;
    readonly summary: string;
  }): Promise<Result<SendTestNotificationResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<SendTestNotificationResult>();
    if (forced) return forced;
    return ok({
      workflowId: `ntf-test-${input.eventType}`,
      auditLogId: 'ig_aud_ntf_test',
    });
  }

  public async listNotificationPreferences(): Promise<
    Result<readonly NotificationPreferenceItem[], ApiProblem>
  > {
    const forced = this.ctx.consumeForcedError<readonly NotificationPreferenceItem[]>();
    if (forced) return forced;
    return ok([...this.notificationPrefsData]);
  }

  public async updateNotificationPreference(input: {
    readonly eventType: string;
    readonly channel: NotificationChannelValue;
    readonly enabled: boolean;
  }): Promise<Result<NotificationPreferenceItem, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<NotificationPreferenceItem>();
    if (forced) return forced;
    const pref: NotificationPreferenceItem = {
      eventType: input.eventType,
      channel: input.channel,
      enabled: input.enabled,
      updatedAt: '2026-12-11T07:00:00Z',
    };
    this.notificationPrefsData = [
      ...this.notificationPrefsData.filter(
        (p) => !(p.eventType === input.eventType && p.channel === input.channel),
      ),
      pref,
    ];
    return ok(pref);
  }
}
