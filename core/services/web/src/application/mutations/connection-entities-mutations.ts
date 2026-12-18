import { recordPlatformMutationOutcome } from '@integrena/ui/network';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import type { SaveConnectionEntityInput, SyncStrategyValue } from '../../domain';
import { useOperatorSession, useOpsLogger, useOpsRepository, useOpsToast } from '../providers';
import { opsQueryKeys } from '../query-keys';

export function useSaveConnectionEntities() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      connectionId,
      entities,
    }: {
      readonly connectionId: string;
      readonly entities: readonly SaveConnectionEntityInput[];
    }) => repo.saveConnectionEntities(connectionId, entities),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'connection.entities.save', result, {
        connection_id: variables.connectionId,
      });
      if (result.ok) {
        toast.success(`Saved ${result.value.length} sync entity configuration(s).`);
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
      logger.error('connection.entities.save.unexpected_error', {
        connection_id: variables.connectionId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useTriggerEntitySync() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      connectionId,
      entityId,
      syncStrategy,
    }: {
      readonly connectionId: string;
      readonly entityId: string;
      readonly syncStrategy?: SyncStrategyValue;
    }) => repo.triggerEntitySync(connectionId, entityId, syncStrategy),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'connection.entity.sync', result, {
        connection_id: variables.connectionId,
        entity_id: variables.entityId,
      });
      if (result.ok) {
        toast.success(`Sync queued (Run: ${result.value.id})`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.connectionsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.workflowsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.dataPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.orphanQuality(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      }
    },
    onError: (error, variables) => {
      logger.error('connection.entity.sync.unexpected_error', {
        connection_id: variables.connectionId,
        entity_id: variables.entityId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useStopEntitySync() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      connectionId,
      entityId,
      clearSchedule = true,
    }: {
      readonly connectionId: string;
      readonly entityId: string;
      readonly clearSchedule?: boolean;
    }) => repo.stopEntitySync(connectionId, entityId, clearSchedule),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'connection.entity.stop', result, {
        connection_id: variables.connectionId,
        entity_id: variables.entityId,
      });
      if (result.ok) {
        toast.success('Entity sync stopped.');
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
      logger.error('connection.entity.stop.unexpected_error', {
        connection_id: variables.connectionId,
        entity_id: variables.entityId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useRemoveConnectionEntity() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      connectionId,
      entityId,
    }: {
      readonly connectionId: string;
      readonly entityId: string;
    }) => repo.removeConnectionEntity(connectionId, entityId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'connection.entity.remove', result, {
        connection_id: variables.connectionId,
        entity_id: variables.entityId,
      });
      if (result.ok) {
        toast.success('Entity removed from connection.');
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
      logger.error('connection.entity.remove.unexpected_error', {
        connection_id: variables.connectionId,
        entity_id: variables.entityId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useResetEntityCheckpoint() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      connectionId,
      entityId,
      reason,
    }: {
      readonly connectionId: string;
      readonly entityId: string;
      readonly reason: string;
    }) => repo.resetEntityCheckpoint(connectionId, entityId, reason),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'connection.entity.reset_checkpoint', result, {
        connection_id: variables.connectionId,
        entity_id: variables.entityId,
      });
      if (result.ok) {
        toast.success('Checkpoint reset — next sync will perform a full pull.');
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
      logger.error('connection.entity.reset_checkpoint.unexpected_error', {
        connection_id: variables.connectionId,
        entity_id: variables.entityId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}
