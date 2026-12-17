import { recordPlatformMutationOutcome } from '@integrena/ui/network';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import type {
  CreateCalendarEventCommand,
  CreatePolicyCommand,
  UpdatePolicyCommand,
} from '../../domain';
import { useOperatorSession, useOpsLogger, useOpsRepository, useOpsToast } from '../providers';
import { opsQueryKeys } from '../query-keys';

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
