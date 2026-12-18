import { recordPlatformMutationOutcome } from '@integrena/ui/network';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import type {
  CreateWebhookEndpointCommand,
  CreateWebhookEventRouteCommand,
  RotateWebhookSecretCommand,
  UpdateWebhookEndpointCommand,
} from '../../domain';
import { useOperatorSession, useOpsLogger, useOpsRepository, useOpsToast } from '../providers';
import { opsQueryKeys } from '../query-keys';

export function useCreateWebhookEndpoint() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (command: CreateWebhookEndpointCommand) => repo.createWebhookEndpoint(command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, command, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'webhook_endpoint.create', result, {
        endpoint_slug: command.endpointSlug,
      });
      if (result.ok) {
        toast.success(`Inbound endpoint "${result.value.endpointSlug}" created.`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.webhookEndpointsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, command) => {
      logger.error('webhook_endpoint.create.unexpected_error', {
        endpoint_slug: command.endpointSlug,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to create inbound webhook endpoint.');
    },
  });
}

export function useUpdateWebhookEndpoint() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      endpointId,
      command,
    }: {
      readonly endpointId: string;
      readonly command: UpdateWebhookEndpointCommand;
    }) => repo.updateWebhookEndpoint(endpointId, command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'webhook_endpoint.update', result, {
        endpoint_id: variables.endpointId,
      });
      if (result.ok) {
        toast.success(
          `Inbound endpoint "${result.value.endpointSlug}" ${result.value.isActive ? 'updated' : 'paused'}.`,
        );
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.webhookEndpointsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, variables) => {
      logger.error('webhook_endpoint.update.unexpected_error', {
        endpoint_id: variables.endpointId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to update inbound webhook endpoint.');
    },
  });
}

export function useRotateWebhookSecret() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      endpointId,
      command,
    }: {
      readonly endpointId: string;
      readonly command: RotateWebhookSecretCommand;
    }) => repo.rotateWebhookSecret(endpointId, command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'webhook_endpoint.rotate_secret', result, {
        endpoint_id: variables.endpointId,
      });
      if (result.ok) {
        toast.success('Webhook signing secret rotated with zero-downtime dual window.');
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.webhookEndpointsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, variables) => {
      logger.error('webhook_endpoint.rotate_secret.unexpected_error', {
        endpoint_id: variables.endpointId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to rotate webhook secret.');
    },
  });
}

export function useDeleteWebhookEndpoint() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (endpointId: string) => repo.deleteWebhookEndpoint(endpointId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, endpointId, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'webhook_endpoint.delete', result, {
        endpoint_id: endpointId,
      });
      if (result.ok) {
        toast.success('Inbound webhook endpoint deleted.');
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.webhookEndpointsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, endpointId) => {
      logger.error('webhook_endpoint.delete.unexpected_error', {
        endpoint_id: endpointId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to delete inbound webhook endpoint.');
    },
  });
}

export function useCreateWebhookEventRoute() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      endpointId,
      command,
    }: {
      readonly endpointId: string;
      readonly command: CreateWebhookEventRouteCommand;
    }) => repo.createWebhookEventRoute(endpointId, command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'webhook_route.create', result, {
        endpoint_id: variables.endpointId,
        event_pattern: variables.command.eventPattern,
      });
      if (result.ok) {
        toast.success(`Added event route "${variables.command.eventPattern}".`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.webhookEndpointsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, variables) => {
      logger.error('webhook_route.create.unexpected_error', {
        endpoint_id: variables.endpointId,
        event_pattern: variables.command.eventPattern,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to add event route.');
    },
  });
}

export function useDeleteWebhookEventRoute() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({ endpointId, routeId }: { readonly endpointId: string; readonly routeId: string }) =>
      repo.deleteWebhookEventRoute(endpointId, routeId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'webhook_route.delete', result, {
        endpoint_id: variables.endpointId,
        route_id: variables.routeId,
      });
      if (result.ok) {
        toast.success('Event route removed.');
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.webhookEndpointsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, variables) => {
      logger.error('webhook_route.delete.unexpected_error', {
        endpoint_id: variables.endpointId,
        route_id: variables.routeId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to remove event route.');
    },
  });
}
