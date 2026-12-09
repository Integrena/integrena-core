import { recordPlatformMutationOutcome } from '@integrena/ui/network';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import type {
  CreateConnectionCommand,
  ReplayExecuteCommand,
  ReplayPreviewRequest,
  SaveConnectionEntityInput,
  UpdateConnectionCommand,
} from '../domain';
import { useOperatorSession, useOpsLogger, useOpsRepository, useOpsToast } from './providers';
import { opsQueryKeys } from './query-keys';

export function useReprocessQuarantine() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({ batchId, reason }: { readonly batchId: string; readonly reason: string }) =>
      repo.reprocessQuarantine(batchId, reason),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'quarantine.reprocess', result, {
        batch_id: variables.batchId,
      });
      if (result.ok) {
        toast.success(`Quarantine reprocess started (Audit: ${result.value.auditLogId})`);
        void queryClient.invalidateQueries({ queryKey: opsQueryKeys.all(scopeOu, scopeSub) });
      }
    },
    onError: (error, variables) => {
      logger.error('quarantine.reprocess.unexpected_error', {
        batch_id: variables.batchId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useReplayExtractionSlice() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      jobId,
      sliceId,
      reason,
    }: {
      readonly jobId: string;
      readonly sliceId: string;
      readonly reason: string;
    }) => repo.replayExtractionSlice(jobId, sliceId, reason),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'extraction.slice_replay', result, {
        job_id: variables.jobId,
        slice_id: variables.sliceId,
      });
      if (result.ok) {
        toast.success(`Slice replay queued (Audit: ${result.value.auditLogId})`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.extractionsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.batchesPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.quarantinePrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.deliveriesPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.healthOverview(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.pipelines(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.lineagePrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      }
    },
    onError: (error, variables) => {
      logger.error('extraction.slice_replay.unexpected_error', {
        job_id: variables.jobId,
        slice_id: variables.sliceId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useReplayDelivery() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      deliveryId,
      reason,
      idempotencyKey,
    }: {
      readonly deliveryId: string;
      readonly reason: string;
      readonly idempotencyKey?: string;
    }) => repo.replayDelivery(deliveryId, reason, idempotencyKey),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'delivery.replay', result, {
        delivery_id: variables.deliveryId,
      });
      if (result.ok) {
        toast.success(
          result.value.wasIdempotencyHit
            ? `Idempotent replay matched (${result.value.replayId})`
            : `Delivery replay triggered (Audit: ${result.value.auditLogId})`,
        );
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.deliveriesPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.batchesPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.healthOverview(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.pipelines(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.lineagePrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      }
    },
    onError: (error, variables) => {
      logger.error('delivery.replay.unexpected_error', {
        delivery_id: variables.deliveryId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function usePreviewReplay() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();

  return useMutation({
    mutationFn: (request: ReplayPreviewRequest) => repo.previewReplay(request),
    onSuccess: (result, variables) => {
      recordPlatformMutationOutcome(logger, 'replay.preview', result, {
        target_id: variables.targetId,
        stage: variables.targetStage,
      });
    },
    onError: (error, variables) => {
      logger.error('replay.preview.unexpected_error', {
        target_id: variables.targetId,
        stage: variables.targetStage,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useExecuteReplay() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (command: ReplayExecuteCommand) => repo.executeReplay(command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'replay.execute', result, {
        target_id: variables.targetId,
        stage: variables.targetStage,
      });
      if (result.ok) {
        toast.success(
          result.value.wasIdempotencyHit
            ? `Idempotent replay matched (${result.value.replayId})`
            : `Replay queued (Audit: ${result.value.auditLogId})`,
        );
        void queryClient.invalidateQueries({ queryKey: opsQueryKeys.all(scopeOu, scopeSub) });
      }
    },
    onError: (error, variables) => {
      logger.error('replay.execute.unexpected_error', {
        target_id: variables.targetId,
        stage: variables.targetStage,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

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
    }: {
      readonly connectionId: string;
      readonly entityId: string;
    }) => repo.triggerEntitySync(connectionId, entityId),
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
          queryKey: opsQueryKeys.recordsPrefix(scopeOu, scopeSub),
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
