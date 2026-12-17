import { type ApiProblem, DataTable } from '@integrena/ui';
import { CalendarClock } from 'lucide-react';
import React, { useCallback, useMemo, useState } from 'react';
import {
  useOperatorSession,
  usePauseSchedule,
  useTriggerSchedule,
  useUnpauseSchedule,
  useWorkflowSchedules,
} from '../../../application';
import type { WorkflowScheduleSummary } from '../../../domain';
import { ApiProblemBanner, AuditedActionDialog, CursorPaginationBar } from '../../shared';
import { TriggerScheduleDialog } from './TriggerScheduleDialog';
import { buildWorkflowScheduleColumns } from './workflow-schedule-columns';

export interface WorkflowSchedulesTabProps {
  readonly canOperate: boolean;
}

export function WorkflowSchedulesTab({
  canOperate,
}: WorkflowSchedulesTabProps): React.JSX.Element {
  const { orgUnitId, subject } = useOperatorSession();
  const schedScopeKey = `${orgUnitId}::${subject}`;
  const [schedPagination, setSchedPagination] = useState<{
    readonly scopeKey: string;
    readonly stack: readonly (string | undefined)[];
  }>({ scopeKey: schedScopeKey, stack: [undefined] });
  const schedTokenStack =
    schedPagination.scopeKey === schedScopeKey ? schedPagination.stack : [undefined];

  const schedulesQuery = useWorkflowSchedules({
    pageSize: 25,
    nextPageToken: schedTokenStack[schedTokenStack.length - 1],
  });
  const schedules = schedulesQuery.data?.items ?? [];
  const nextSchedToken = schedulesQuery.data?.nextPageToken ?? null;

  const {
    reset: resetPause,
    mutateAsync: mutatePauseAsync,
    isPending: isPausePending,
    data: pauseData,
  } = usePauseSchedule();
  const {
    reset: resetUnpause,
    mutateAsync: mutateUnpauseAsync,
    isPending: isUnpausePending,
    data: unpauseData,
  } = useUnpauseSchedule();
  const {
    mutateAsync: mutateTriggerAsync,
    isPending: isTriggerPending,
    variables: triggeringScheduleId,
  } = useTriggerSchedule();

  const [scheduleModal, setScheduleModal] = useState<{
    readonly mode: 'pause' | 'unpause';
    readonly schedule: WorkflowScheduleSummary;
  } | null>(null);
  const [scheduleDialogError, setScheduleDialogError] = useState<ApiProblem | null>(null);
  const [triggerModalSchedule, setTriggerModalSchedule] = useState<WorkflowScheduleSummary | null>(
    null,
  );
  const [triggerProblem, setTriggerProblem] = useState<ApiProblem | null>(null);

  const isSchedulePending = scheduleModal?.mode === 'pause' ? isPausePending : isUnpausePending;
  const activeMutationData = scheduleModal?.mode === 'pause' ? pauseData : unpauseData;
  const activeProblem =
    scheduleDialogError ??
    (activeMutationData && !activeMutationData.ok ? activeMutationData.error : null);

  const handleRequestTrigger = useCallback((sched: WorkflowScheduleSummary) => {
    setTriggerProblem(null);
    setTriggerModalSchedule(sched);
  }, []);

  const handleRequestPause = useCallback(
    (sched: WorkflowScheduleSummary) => {
      resetPause();
      setScheduleDialogError(null);
      setScheduleModal({ mode: 'pause', schedule: sched });
    },
    [resetPause],
  );

  const handleRequestUnpause = useCallback(
    (sched: WorkflowScheduleSummary) => {
      resetUnpause();
      setScheduleDialogError(null);
      setScheduleModal({ mode: 'unpause', schedule: sched });
    },
    [resetUnpause],
  );

  const handleScheduleDialogConfirm = async ({
    reason,
  }: {
    readonly reason: string;
  }): Promise<boolean> => {
    if (!scheduleModal) return false;
    setScheduleDialogError(null);
    try {
      const res =
        scheduleModal.mode === 'pause'
          ? await mutatePauseAsync({ scheduleId: scheduleModal.schedule.scheduleId, reason })
          : await mutateUnpauseAsync({ scheduleId: scheduleModal.schedule.scheduleId, reason });
      return res.ok;
    } catch (error) {
      setScheduleDialogError({
        code: 'NETWORK_FAILURE',
        status: 0,
        message: error instanceof Error ? error.message : 'Unable to update schedule state.',
      });
      return false;
    }
  };

  const handleConfirmTrigger = async (): Promise<void> => {
    if (!triggerModalSchedule) return;
    setTriggerProblem(null);
    try {
      const res = await mutateTriggerAsync(triggerModalSchedule.scheduleId);
      if (res.ok) setTriggerModalSchedule(null);
      else setTriggerProblem(res.error);
    } catch (error) {
      setTriggerProblem({
        code: 'NETWORK_FAILURE',
        status: 0,
        message: error instanceof Error ? error.message : 'Unable to trigger schedule.',
      });
    }
  };

  const columns = useMemo(
    () =>
      buildWorkflowScheduleColumns({
        canOperate,
        isTriggerPending,
        triggeringScheduleId,
        onRequestTrigger: handleRequestTrigger,
        onRequestPause: handleRequestPause,
        onRequestUnpause: handleRequestUnpause,
      }),
    [
      canOperate,
      handleRequestPause,
      handleRequestTrigger,
      handleRequestUnpause,
      isTriggerPending,
      triggeringScheduleId,
    ],
  );

  return (
    <div className="space-y-4">
      <ApiProblemBanner
        problem={schedulesQuery.problem}
        onRetry={() => void schedulesQuery.refetch()}
      />

      <DataTable
        variant="grid"
        columns={columns}
        data={schedules}
        getRowId={(s) => s.scheduleId}
        isLoading={schedulesQuery.isLoading}
        ariaLabel="Recurring workflow schedules"
        emptyIcon={<CalendarClock aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No schedules registered"
      />

      {schedTokenStack.length > 1 || Boolean(nextSchedToken) ? (
        <CursorPaginationBar
          itemCount={schedules.length}
          pageNumber={schedTokenStack.length}
          itemNoun="schedules"
          hasPrevious={schedTokenStack.length > 1}
          hasNext={Boolean(nextSchedToken)}
          isFetching={schedulesQuery.isFetching}
          onPrevious={() =>
            setSchedPagination({ scopeKey: schedScopeKey, stack: schedTokenStack.slice(0, -1) })
          }
          onNext={() => {
            if (nextSchedToken) {
              setSchedPagination({
                scopeKey: schedScopeKey,
                stack: [...schedTokenStack, nextSchedToken],
              });
            }
          }}
        />
      ) : null}

      <AuditedActionDialog
        open={scheduleModal !== null}
        onOpenChange={(open) => {
          if (!open) {
            setScheduleDialogError(null);
            setScheduleModal(null);
          }
        }}
        title={scheduleModal?.mode === 'pause' ? 'Pause Schedule' : 'Resume Schedule'}
        description={
          scheduleModal?.mode === 'pause'
            ? 'Pausing halts future automated runs until resumed.'
            : 'Resuming restores automatic cadence execution.'
        }
        targetLabel="Schedule"
        targetId={scheduleModal?.schedule.displayName ?? scheduleModal?.schedule.scheduleId ?? ''}
        confirmLabel={scheduleModal?.mode === 'pause' ? 'Confirm Pause' : 'Confirm Resume'}
        isPending={isSchedulePending}
        problem={activeProblem}
        onConfirm={handleScheduleDialogConfirm}
      />

      <TriggerScheduleDialog
        schedule={triggerModalSchedule}
        isPending={isTriggerPending}
        problem={triggerProblem}
        onClose={() => {
          setTriggerProblem(null);
          setTriggerModalSchedule(null);
        }}
        onConfirm={handleConfirmTrigger}
      />
    </div>
  );
}
