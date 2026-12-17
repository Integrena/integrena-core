import {
  type ApiProblem,
  Button,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@integrena/ui';
import React from 'react';
import type { WorkflowScheduleSummary } from '../../../domain';
import { ApiProblemBanner } from '../../shared';

export interface TriggerScheduleDialogProps {
  readonly schedule: WorkflowScheduleSummary | null;
  readonly isPending: boolean;
  readonly problem: ApiProblem | null;
  readonly onClose: () => void;
  readonly onConfirm: () => Promise<void>;
}

export function TriggerScheduleDialog({
  schedule,
  isPending,
  problem,
  onClose,
  onConfirm,
}: TriggerScheduleDialogProps): React.JSX.Element {
  return (
    <Dialog
      open={schedule !== null}
      onOpenChange={(open) => {
        if (!open && !isPending) onClose();
      }}
    >
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>Trigger Schedule Immediately</DialogTitle>
          <DialogDescription>
            Start an immediate workflow run for{' '}
            <span className="font-semibold text-foreground">
              {schedule?.displayName ?? schedule?.scheduleId}
            </span>
            .
          </DialogDescription>
        </DialogHeader>
        <ApiProblemBanner problem={problem} />
        <DialogFooter>
          <Button type="button" variant="outline" disabled={isPending} onClick={onClose}>
            Cancel
          </Button>
          <Button type="button" disabled={isPending} onClick={() => void onConfirm()}>
            {isPending ? 'Triggering...' : 'Confirm Trigger'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
