import { recordPlatformMutationOutcome } from '@integrena/ui/network';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import type {
  CreateCalendarEventCommand,
  CreateConnectionCommand,
  CreatePolicyCommand,
  CreateWebhookEndpointCommand,
  CreateWebhookEventRouteCommand,
  NotificationChannelValue,
  NotificationSeverityValue,
  ReplayExecuteCommand,
  ReplayPreviewRequest,
  RotateWebhookSecretCommand,
  SaveConnectionEntityInput,
  SyncStrategyValue,
  UpdateConnectionCommand,
  UpdatePolicyCommand,
  UpdateWebhookEndpointCommand,
  UpsertNotificationRouteCommand,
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
          queryKey: opsQueryKeys.workflowsPrefix(scopeOu, scopeSub),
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
          queryKey: opsQueryKeys.dataPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.workflowsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.connectionsPrefix(scopeOu, scopeSub),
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

export function useCancelWorkflow() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      workflowId,
      reason,
      runId,
    }: {
      readonly workflowId: string;
      readonly reason: string;
      readonly runId?: string;
    }) => repo.cancelWorkflow(workflowId, reason, runId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'workflow.cancel', result, {
        workflow_id: variables.workflowId,
      });
      if (result.ok) {
        toast.success(`Cancellation requested (Audit: ${result.value.auditLogId})`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.workflowsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.connectionsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      }
    },
    onError: (error, variables) => {
      logger.error('workflow.cancel.unexpected_error', {
        workflow_id: variables.workflowId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useTerminateWorkflow() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({
      workflowId,
      reason,
      runId,
    }: {
      readonly workflowId: string;
      readonly reason: string;
      readonly runId?: string;
    }) => repo.terminateWorkflow(workflowId, reason, runId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'workflow.terminate', result, {
        workflow_id: variables.workflowId,
      });
      if (result.ok) {
        toast.success(`Workflow terminated (Audit: ${result.value.auditLogId})`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.workflowsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.connectionsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      }
    },
    onError: (error, variables) => {
      logger.error('workflow.terminate.unexpected_error', {
        workflow_id: variables.workflowId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function usePauseSchedule() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({ scheduleId, reason }: { readonly scheduleId: string; readonly reason: string }) =>
      repo.pauseSchedule(scheduleId, reason),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'schedule.pause', result, {
        schedule_id: variables.scheduleId,
      });
      if (result.ok) {
        toast.success(`Schedule paused (Audit: ${result.value.auditLogId})`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.workflowsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      }
    },
    onError: (error, variables) => {
      logger.error('schedule.pause.unexpected_error', {
        schedule_id: variables.scheduleId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useUnpauseSchedule() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({ scheduleId, reason }: { readonly scheduleId: string; readonly reason: string }) =>
      repo.unpauseSchedule(scheduleId, reason),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'schedule.unpause', result, {
        schedule_id: variables.scheduleId,
      });
      if (result.ok) {
        toast.success(`Schedule resumed (Audit: ${result.value.auditLogId})`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.workflowsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      }
    },
    onError: (error, variables) => {
      logger.error('schedule.unpause.unexpected_error', {
        schedule_id: variables.scheduleId,
        detail: error instanceof Error ? error.message : String(error),
      });
    },
  });
}

export function useTriggerSchedule() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (scheduleId: string) => repo.triggerSchedule(scheduleId),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, scheduleId, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'schedule.trigger', result, {
        schedule_id: scheduleId,
      });
      if (result.ok) {
        toast.success('Schedule triggered immediately.');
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
    onError: (error, scheduleId) => {
      logger.error('schedule.trigger.unexpected_error', {
        schedule_id: scheduleId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Unexpected error while triggering schedule.');
    },
  });
}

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

export function useCreatePolicy() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (command: CreatePolicyCommand) => repo.createPolicy(command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, command, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'policy.create', result, {
        policy_key: command.policyKey,
        policy_type: command.policyType,
      });
      if (result.ok) {
        toast.success(`Policy "${result.value.name}" created.`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.policiesPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, command) => {
      logger.error('policy.create.unexpected_error', {
        policy_key: command.policyKey,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to create policy.');
    },
  });
}

export function useUpdatePolicy() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (command: UpdatePolicyCommand) => repo.updatePolicy(command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, command, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'policy.update', result, {
        policy_id: command.policyId,
      });
      if (result.ok) {
        toast.success(`Policy "${result.value.name}" updated (v${result.value.version}).`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.policiesPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, command) => {
      logger.error('policy.update.unexpected_error', {
        policy_id: command.policyId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to update policy.');
    },
  });
}

export function useDeletePolicy() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({ policyId, reason }: { readonly policyId: string; readonly reason: string }) =>
      repo.deletePolicy(policyId, reason),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'policy.delete', result, {
        policy_id: variables.policyId,
      });
      if (result.ok) {
        toast.success('Policy deleted.');
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.policiesPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, variables) => {
      logger.error('policy.delete.unexpected_error', {
        policy_id: variables.policyId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to delete policy.');
    },
  });
}

export function useCreateCalendarEvent() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: (command: CreateCalendarEventCommand) => repo.createCalendarEvent(command),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, command, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'calendar_event.create', result, {
        event_date: command.eventDate,
        kind: command.kind,
      });
      if (result.ok) {
        toast.success(`Added calendar blackout "${command.name}".`);
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.calendarEventsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, command) => {
      logger.error('calendar_event.create.unexpected_error', {
        event_date: command.eventDate,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to add calendar event.');
    },
  });
}

export function useDeleteCalendarEvent() {
  const repo = useOpsRepository();
  const logger = useOpsLogger();
  const toast = useOpsToast();
  const { orgUnitId, subject } = useOperatorSession();
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: ({ eventId, reason }: { readonly eventId: string; readonly reason: string }) =>
      repo.deleteCalendarEvent(eventId, reason),
    onMutate: () => ({ orgUnitId, subject }),
    onSuccess: (result, variables, context) => {
      const scopeOu = context?.orgUnitId ?? orgUnitId;
      const scopeSub = context?.subject ?? subject;
      recordPlatformMutationOutcome(logger, 'calendar_event.delete', result, {
        event_id: variables.eventId,
      });
      if (result.ok) {
        toast.success('Calendar event removed.');
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.calendarEventsPrefix(scopeOu, scopeSub),
        });
        void queryClient.invalidateQueries({
          queryKey: opsQueryKeys.auditLogPrefix(scopeOu, scopeSub),
        });
      } else {
        toast.error(result.error.message);
      }
    },
    onError: (error, variables) => {
      logger.error('calendar_event.delete.unexpected_error', {
        event_id: variables.eventId,
        detail: error instanceof Error ? error.message : String(error),
      });
      toast.error('Failed to remove calendar event.');
    },
  });
}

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
