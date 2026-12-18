import React from 'react';
import { Button } from '../ui/button';
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog';
import { Label } from '../ui/label';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';

export interface ReplayStageOption {
  readonly value: string;
  readonly label: string;
}

export interface ReplayPayloadDialogProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly title?: string;
  readonly stageLabel?: string;
  readonly stages: readonly ReplayStageOption[];
  readonly selectedStage: string;
  readonly onSelectStage: (stage: string) => void;
  readonly stageSelectAriaLabel?: string;
  readonly alertBanner?: React.ReactNode;
  readonly validationError?: React.ReactNode;
  readonly submitLabel?: string;
  readonly submittingLabel?: string;
  readonly isSubmitting?: boolean;
  readonly canSubmit?: boolean;
  readonly onSubmit: () => void;
  readonly children: React.ReactNode;
}

/**
 * Shared business replay payload editor modal shell for stage-selective modify-and-replay flows.
 */
export function ReplayPayloadDialog({
  open,
  onOpenChange,
  title = 'Modify & Replay',
  stageLabel = 'Injection Stage',
  stages,
  selectedStage,
  onSelectStage,
  stageSelectAriaLabel = 'Select modify and replay stage',
  alertBanner,
  validationError,
  submitLabel = 'Commit Patch & Replay',
  submittingLabel = 'Creating Child Trace...',
  isSubmitting = false,
  canSubmit = true,
  onSubmit,
  children,
}: ReplayPayloadDialogProps) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-5xl">
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
        </DialogHeader>

        {alertBanner}

        <div className="space-y-4">
          {stages.length > 0 ? (
            <div className="max-w-md space-y-1.5">
              <Label>{stageLabel}</Label>
              <Select value={selectedStage} onValueChange={onSelectStage}>
                <SelectTrigger aria-label={stageSelectAriaLabel}>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {stages.map((stage) => (
                    <SelectItem key={stage.value} value={stage.value}>
                      {stage.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          ) : null}

          {children}

          {validationError}
        </div>

        <DialogFooter>
          <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button type="button" disabled={!canSubmit || isSubmitting} onClick={onSubmit}>
            {isSubmitting ? submittingLabel : submitLabel}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
