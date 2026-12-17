import { recordPlatformMutationOutcome } from '@integrena/ui/network';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import type { CreateConnectionCommand, UpdateConnectionCommand } from '../../domain';
import { useOperatorSession, useOpsLogger, useOpsRepository, useOpsToast } from '../providers';
import { opsQueryKeys } from '../query-keys';

export function useCreateConnection() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (command: CreateConnectionCommand) => repo.createConnection(command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'connection.create', result, { slug: variables.slug });
      if (result.ok) {
        toast.success(`Connection "${result.value.name}" created.`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.connectionsPrefix(scopeOu, scopeSub),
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
      logger.error('connection.create.unexpected_error', {
        slug: variables.slug,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useUpdateConnection() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (command: UpdateConnectionCommand) => repo.updateConnection(command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'connection.update', result, {
        connection_id: variables.connectionId,
      });
      if (result.ok) {
        toast.success(`Connection "${result.value.name}" updated.`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.connectionsPrefix(scopeOu, scopeSub),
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
      logger.error('connection.update.unexpected_error', {
        connection_id: variables.connectionId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useDeleteConnection() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (connectionId: string) => repo.deleteConnection(connectionId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, connectionId, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'connection.delete', result, {
        connection_id: connectionId,
      });
      if (result.ok) {
        toast.success('Connection deleted.');
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.connectionsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.workflowsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      }
    },
    onError: (error, connectionId) => {
      logger.error('connection.delete.unexpected_error', {
        connection_id: connectionId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useTestConnection() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (connectionId: string) => repo.testConnection(connectionId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, connectionId, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'connection.test', result, {
        connection_id: connectionId,
      });
      if (result.ok) {
        toast.success(`Connection test: ${result.value.status} (${result.value.detail})`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.connectionsPrefix(scopeOu, scopeSub),
        });
      }
    },
    onError: (error, connectionId) => {
      logger.error('connection.test.unexpected_error', {
        connection_id: connectionId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useDiscoverConnectionEntities() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();

  return useMutation({
    mutationFn: (connectionId: string) => repo.discoverConnectionEntities(connectionId),
    onSuccess: (result, connectionId) => {
      recordPlatformMutationOutcome(logger, 'connection.discover', result, {
        connection_id: connectionId,
      });
    },
    onError: (error, connectionId) => {
      logger.error('connection.discover.unexpected_error', {
        connection_id: connectionId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}
