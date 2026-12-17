import { recordPlatformMutationOutcome } from '@integrena/ui/network';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import type {
  NotificationChannelValue,
  NotificationSeverityValue,
  UpsertNotificationRouteCommand,
} from '../../domain';
import { useOperatorSession, useOpsLogger, useOpsRepository, useOpsToast } from '../providers';
import { opsQueryKeys } from '../query-keys';

export function useMarkNotificationRead() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (notificationId: string) => repo.markNotificationRead(notificationId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, notificationId, context) => {
      recordPlatformMutationOutcome(logger, 'notification.mark_read', result, {
        notification_id: notificationId,
      });
      if (result.ok) {
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.notificationsPrefix(
            context?.orgUnitId ?? orgUnitId,
            context?.subject ?? subject,
          ),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, notificationId) => {
      logger.error('notification.mark_read.unexpected_error', {
        notification_id: notificationId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to mark notification as read.');
    },
  });
}

export function useMarkAllNotificationsRead() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: () => repo.markAllNotificationsRead(),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, _vars, context) => {
      recordPlatformMutationOutcome(logger, 'notification.mark_all_read', result);
      if (result.ok) {
        toast.success('All notifications marked as read.');
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.notificationsPrefix(
            context?.orgUnitId ?? orgUnitId,
            context?.subject ?? subject,
          ),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error) => {
      logger.error('notification.mark_all_read.unexpected_error', {
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to mark notifications as read.');
    },
  });
}

export function useAcknowledgeNotification() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (notificationId: string) => repo.acknowledgeNotification(notificationId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, notificationId, context) => {
      recordPlatformMutationOutcome(logger, 'notification.acknowledge', result, {
        notification_id: notificationId,
      });
      if (result.ok) {
        toast.success('Alert acknowledged.');
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.notificationsPrefix(
            context?.orgUnitId ?? orgUnitId,
            context?.subject ?? subject,
          ),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, notificationId) => {
      logger.error('notification.acknowledge.unexpected_error', {
        notification_id: notificationId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to acknowledge alert.');
    },
  });
}

export function useRetryNotificationDelivery() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({ deliveryId, reason }: { readonly deliveryId: string; readonly reason: string }) =>
      repo.retryNotificationDelivery(deliveryId, reason),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'notification.delivery_retry', result, {
        delivery_id: variables.deliveryId,
      });
      if (result.ok) {
        toast.success(`Delivery retry queued (${result.value.workflowId})`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.notificationsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.workflowsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      }
    },
    onError: (error, variables) => {
      logger.error('notification.delivery_retry.unexpected_error', {
        delivery_id: variables.deliveryId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useUpsertNotificationRoute() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (command: UpsertNotificationRouteCommand) => repo.upsertNotificationRoute(command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, command, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'notification.route_upsert', result, {
        event_type: command.eventType,
        channel: command.channel,
      });
      if (result.ok) {
        toast.success(`Alert rule "${result.value.name}" saved.`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.notificationsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(`Failed to save alert rule: ${result.error.message}`);
      }
    },
    onError: (error, command) => {
      const detail = error instanceof Error ? error.message : String(error);
      logger.error('notification.route_upsert.unexpected_error', {
        event_type: command.eventType,
        detail,
      });
      toast.error(`Failed to save alert rule: ${detail}`);
    },
  });
}

export function useDeleteNotificationRoute() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (routeId: string) => repo.deleteNotificationRoute(routeId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, routeId, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'notification.route_delete', result, {
        route_id: routeId,
      });
      if (result.ok) {
        toast.success('Alert rule deleted.');
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.notificationsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, routeId) => {
      logger.error('notification.route_delete.unexpected_error', {
        route_id: routeId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to delete alert rule.');
    },
  });
}

export function useSendTestNotification() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (input: {
      readonly eventType: string;
      readonly severity: NotificationSeverityValue;
      readonly title: string;
      readonly summary: string;
    }) => repo.sendTestNotification(input),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, input, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'notification.test_send', result, {
        event_type: input.eventType,
        severity: input.severity,
      });
      if (result.ok) {
        toast.success(`Test notification dispatched (${result.value.workflowId})`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.notificationsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.workflowsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, input) => {
      logger.error('notification.test_send.unexpected_error', {
        event_type: input.eventType,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to send test notification.');
    },
  });
}

export function useUpdateNotificationPreference() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (input: {
      readonly eventType: string;
      readonly channel: NotificationChannelValue;
      readonly enabled: boolean;
    }) => repo.updateNotificationPreference(input),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, input, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'notification.preference_update', result, {
        event_type: input.eventType,
        channel: input.channel,
      });
      if (result.ok) {
        toast.success('Notification preference updated.');
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.notificationsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, input) => {
      logger.error('notification.preference_update.unexpected_error', {
        event_type: input.eventType,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to update notification preference.');
    },
  });
}
