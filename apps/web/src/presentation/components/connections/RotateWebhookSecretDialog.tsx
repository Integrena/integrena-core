import {
  Button,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  Input,
  Label,
} from '@integrena/ui';
import React, { useEffect, useId, useState } from 'react';
import type { RotateWebhookSecretCommand } from '../../../domain';

const DEFAULT_ROTATE_REASON = 'Scheduled zero-downtime key rotation';

export interface RotateWebhookSecretDialogProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly endpointName: string;
  readonly isPending: boolean;
  readonly onSubmit: (command: RotateWebhookSecretCommand) => Promise<boolean>;
}

export function RotateWebhookSecretDialog({
  open,
  onOpenChange,
  endpointName,
  isPending,
  onSubmit,
}: RotateWebhookSecretDialogProps): React.JSX.Element {
  const idPrefix = useId();
  const refId = `${idPrefix}-ref`;
  const reasonId = `${idPrefix}-reason`;

  const [secretRef, setSecretRef] = useState('');
  const [reason, setReason] = useState(DEFAULT_ROTATE_REASON);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) {
      setSecretRef('');
      setReason(DEFAULT_ROTATE_REASON);
      setError(null);
    }
  }, [endpointName, open]);

  const handleOpenChange = (next: boolean): void => {
    if (!next && isPending) return;
    onOpenChange(next);
  };

  const handleSubmit = async (e: React.FormEvent): Promise<void> => {
    e.preventDefault();
    setError(null);
    if (!secretRef.trim()) {
      setError('New secret reference is required.');
      return;
    }
    if (reason.trim().length < 5) {
      setError('Audit reason must be at least 5 characters.');
      return;
    }
    const ok = await onSubmit({
      newPrimarySecretRef: secretRef.trim(),
      reason: reason.trim(),
    });
    if (ok) {
      onOpenChange(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={handleOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>Rotate Webhook Signing Secret</DialogTitle>
          <DialogDescription>
            Promotes the current primary secret of &ldquo;{endpointName}&rdquo; to secondary for a
            zero-downtime dual-verification window.
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={(e) => void handleSubmit(e)} className="space-y-4">
          <div className="space-y-1.5">
            <Label htmlFor={refId}>New Primary Secret Ref</Label>
            <Input
              id={refId}
              value={secretRef}
              placeholder="secret/oracle-mdm-hmac-v2"
              onChange={(e) => setSecretRef(e.target.value)}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor={reasonId}>Audit Reason</Label>
            <Input
              id={reasonId}
              value={reason}
              onChange={(e) => setReason(e.target.value)}
            />
          </div>
          {error ? (
            <p role="alert" className="text-xs font-medium text-destructive">
              {error}
            </p>
          ) : null}
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={isPending}
              onClick={() => handleOpenChange(false)}
            >
              Cancel
            </Button>
            <Button type="submit" disabled={isPending}>
              {isPending ? 'Rotating...' : 'Rotate Secret'}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
