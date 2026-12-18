import { recordPlatformMutationOutcome } from '@integrena/ui/network';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import type { ReplayExecuteCommand, ReplayPreviewRequest } from '../../domain';
import { useOperatorSession, useOpsLogger, useOpsRepository, useOpsToast } from '../providers';
import { opsQueryKeys } from '../query-keys';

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
