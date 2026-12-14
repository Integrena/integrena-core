import {
  type ApiProblem,
  Button,
  CopyableIdPill,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  Input,
  Label,
  Textarea,
} from '@integrena/ui';
import { Loader2, ShieldCheck } from 'lucide-react';
import React, { useEffect, useId, useRef, useState } from 'react';
import { ApiProblemBanner } from './ApiProblemBanner';

export interface AuditedActionDialogProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly title: string;
  readonly description: string;
  readonly targetLabel: string;
  readonly targetId: string;
  readonly confirmLabel: string;
  readonly confirmVariant?: 'default' | 'destructive';
  readonly reasonPlaceholder?: string;
  readonly showIdempotencyKey?: boolean;
  readonly isPending?: boolean;
  readonly problem?: ApiProblem | null;
  readonly onConfirm: (payload: {
    readonly reason: string;
    readonly idempotencyKey?: string;
  }) => Promise<boolean> | boolean;
}

export function AuditedActionDialog({
  open,
  onOpenChange,
  title,
  description,
  targetLabel,
  targetId,
  confirmLabel,
  confirmVariant = 'default',
  reasonPlaceholder = 'e.g. INC-48219: MDM endpoint recovered after maintenance window',
  showIdempotencyKey = false,
  isPending = false,
  problem = null,
  onConfirm,
}: AuditedActionDialogProps): React.JSX.Element {
  const [reason, setReason] = useState('');
  const [idempotencyKey, setIdempotencyKey] = useState('');
  const [validationError, setValidationError] = useState<string | null>(null);
  const activeTargetRef = useRef(targetId);
  const reasonId = useId();
  const idempotencyId = useId();

  useEffect(() => {
    activeTargetRef.current = targetId;
    if (!open) {
      setReason('');
      setIdempotencyKey('');
      setValidationError(null);
    }
  }, [open, targetId]);

  const handleOpenChange = (nextOpen: boolean) => {
    if (!nextOpen && isPending) {
      return;
    }
    if (!nextOpen) {
      setReason('');
      setIdempotencyKey('');
      setValidationError(null);
    }
    onOpenChange(nextOpen);
  };

  const handleSubmit = async (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (isPending) {
      return;
    }
    const trimmedReason = reason.trim();
    if (trimmedReason.length < 5 || trimmedReason.length > 500) {
      setValidationError(
        'Enter an operational reason or incident ticket (5–500 characters) for the NERC CIP audit log.',
      );
      return;
    }
    setValidationError(null);
    const trimmedKey = idempotencyKey.trim();
    const submittedTargetId = targetId;
    try {
      const succeeded = await onConfirm({
        reason: trimmedReason,
        idempotencyKey: trimmedKey.length > 0 ? trimmedKey : undefined,
      });
      if (succeeded && activeTargetRef.current === submittedTargetId) {
        setReason('');
        setIdempotencyKey('');
        setValidationError(null);
        onOpenChange(false);
      }
    } catch (error) {
      setValidationError(
        error instanceof Error
          ? error.message
          : 'Unexpected error while submitting audited action.',
      );
    }
  };

  return (
    <Dialog open={open} onOpenChange={handleOpenChange}>
      <DialogContent
        className="sm:max-w-lg"
        onEscapeKeyDown={(event) => {
          if (isPending) {
            event.preventDefault();
          }
        }}
        onPointerDownOutside={(event) => {
          if (isPending) {
            event.preventDefault();
          }
        }}
      >
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <ShieldCheck aria-hidden="true" className="h-5 w-5 text-primary" />
            <span>{title}</span>
          </DialogTitle>
          <DialogDescription>{description}</DialogDescription>
        </DialogHeader>

        <form noValidate onSubmit={(e) => void handleSubmit(e)} className="space-y-4">
          <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border bg-muted/40 px-3 py-2 text-xs">
            <span className="font-medium text-muted-foreground">{targetLabel}</span>
            <CopyableIdPill value={targetId} truncateLength={28} />
          </div>

          <ApiProblemBanner problem={problem} titlePrefix="Audited Action Rejected" />

          <div className="space-y-1.5">
            <div className="flex items-center justify-between gap-2">
              <Label htmlFor={reasonId}>
                Audit Reason / Incident Ticket <span className="text-destructive">*</span>
              </Label>
              <span
                className={`font-mono text-xs tabular-nums ${
                  reason.trim().length > 0 && reason.trim().length < 5
                    ? 'text-status-warning-fg'
                    : 'text-muted-foreground'
                }`}
              >
                {reason.length} / 500
              </span>
            </div>
            <Textarea
              id={reasonId}
              rows={3}
              maxLength={500}
              aria-required="true"
              placeholder={reasonPlaceholder}
              value={reason}
              onChange={(event) => {
                setReason(event.target.value);
                if (validationError) {
                  setValidationError(null);
                }
              }}
              disabled={isPending}
            />
            {validationError ? (
              <p role="alert" className="text-xs font-medium text-destructive">
                {validationError}
              </p>
            ) : (
              <p className="text-xs text-muted-foreground">
                Recorded permanently in the immutable operator audit ledger with your OIDC subject.
              </p>
            )}
          </div>

          {showIdempotencyKey ? (
            <div className="space-y-1.5">
              <Label htmlFor={idempotencyId}>Idempotency Key (Optional)</Label>
              <Input
                id={idempotencyId}
                placeholder="e.g. inc-48219-replay-01"
                value={idempotencyKey}
                onChange={(event) => setIdempotencyKey(event.target.value)}
                disabled={isPending}
              />
              <p className="text-xs text-muted-foreground">
                Supply a key to guarantee safe retry deduplication across duplicate clicks.
              </p>
            </div>
          ) : null}

          <DialogFooter className="gap-2 pt-2">
            <Button
              type="button"
              variant="outline"
              onClick={() => handleOpenChange(false)}
              disabled={isPending}
            >
              Cancel
            </Button>
            <Button type="submit" variant={confirmVariant} disabled={isPending}>
              {isPending ? <Loader2 aria-hidden="true" className="mr-2 h-4 w-4 animate-spin" /> : null}
              {confirmLabel}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
