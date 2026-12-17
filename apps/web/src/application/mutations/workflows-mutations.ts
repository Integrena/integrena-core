import { recordPlatformMutationOutcome } from '@integrena/ui/network';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { useOperatorSession, useOpsLogger, useOpsRepository, useOpsToast } from '../providers';
import { opsQueryKeys } from '../query-keys';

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
