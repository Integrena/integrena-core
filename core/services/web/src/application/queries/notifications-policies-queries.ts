import { type PlatformResultQueryView } from '@integrena/ui/network';
import {
  type NotificationDeliveriesPage,
  type NotificationInboxPage,
  type NotificationPreferenceItem,
  type NotificationRouteItem,
  type PolicyRecord,
  type PolicyTypeDescriptor,
  type UtilityCalendarEvent,
  type WebhookEndpoint,
} from '../../domain';
import type {
  ListCalendarEventsParams,
  ListNotificationDeliveriesParams,
  ListNotificationInboxParams,
  ListPoliciesParams,
} from '../../ports';
import { opsQueryKeys } from '../query-keys';
import { NOTIFICATION_UNREAD_POLL_MS, useScopedResultQuery } from './_helpers';

export function useNotificationInbox(
  params?: ListNotificationInboxParams,
  options?: { readonly enabled?: boolean },
): PlatformResultQueryView<NotificationInboxPage> {
  return useScopedResultQuery({
    enabled: options?.enabled ?? true,
    queryKey: (orgUnitId, subject) => opsQueryKeys.notificationInbox(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listNotificationInbox(params, signal),
    staleMs: 10_000,
    keepPrevious: true,
  });
}

export function useNotificationUnreadCount(): PlatformResultQueryView<number> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.notificationUnreadCount,
    queryFn: (repo, signal) => repo.getNotificationUnreadCount(signal),
    staleMs: 15_000,
    refetchInterval: NOTIFICATION_UNREAD_POLL_MS,
  });
}

export function useNotificationDeliveries(
  params?: ListNotificationDeliveriesParams,
): PlatformResultQueryView<NotificationDeliveriesPage> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) =>
      opsQueryKeys.notificationDeliveries(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listNotificationDeliveries(params, signal),
    staleMs: 10_000,
    keepPrevious: true,
  });
}

export function useNotificationRoutes(): PlatformResultQueryView<
  readonly NotificationRouteItem[]
> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.notificationRoutes,
    queryFn: (repo, signal) => repo.listNotificationRoutes(signal),
    staleMs: 15_000,
  });
}

export function useNotificationPreferences(): PlatformResultQueryView<
  readonly NotificationPreferenceItem[]
> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.notificationPreferences,
    queryFn: (repo, signal) => repo.listNotificationPreferences(signal),
    staleMs: 15_000,
  });
}

export function usePolicyTypes(): PlatformResultQueryView<readonly PolicyTypeDescriptor[]> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.policyTypes,
    queryFn: (repo, signal) => repo.listPolicyTypes(signal),
    staleMs: 60_000,
  });
}

export function usePolicies(
  params?: ListPoliciesParams,
): PlatformResultQueryView<readonly PolicyRecord[]> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) => opsQueryKeys.policiesList(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listPolicies(params, signal),
    staleMs: 15_000,
  });
}

export function useCalendarEvents(
  params?: ListCalendarEventsParams,
): PlatformResultQueryView<readonly UtilityCalendarEvent[]> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) => opsQueryKeys.calendarEvents(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listCalendarEvents(params, signal),
    staleMs: 15_000,
  });
}

export function useWebhookEndpoints(
  boundConnectionId?: string,
): PlatformResultQueryView<readonly WebhookEndpoint[]> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) =>
      opsQueryKeys.webhookEndpoints(orgUnitId, subject, boundConnectionId),
    queryFn: (repo, signal) => repo.listWebhookEndpoints(boundConnectionId, signal),
    staleMs: 15_000,
  });
}
