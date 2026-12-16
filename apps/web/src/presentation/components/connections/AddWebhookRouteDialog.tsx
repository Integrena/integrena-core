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
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import React, { useEffect, useId, useState } from 'react';
import {
  type ConnectionEntityConfig,
  type CreateWebhookEventRouteCommand,
  WebhookDispatchMode,
  type WebhookDispatchModeValue,
  WebhookPayloadSemantic,
  type WebhookPayloadSemanticValue,
} from '../../../domain';

const CORRELATION_KEY_PATH_RE = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$/;
const DEFAULT_EVENT_PATTERN = 'mdm.remote_disconnect.requested';
const DEFAULT_WORKFLOW_TARGET = 'energy.RemoteDisconnectBatchWorkflow';
const DEFAULT_SIGNAL_CORRELATION_PATH = 'hes_command_id';

export interface AddWebhookRouteDialogProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly endpointName: string;
  readonly entities: readonly ConnectionEntityConfig[];
  readonly isPending: boolean;
  readonly onSubmit: (command: CreateWebhookEventRouteCommand) => Promise<boolean>;
}

export function AddWebhookRouteDialog({
  open,
  onOpenChange,
  endpointName,
  entities,
  isPending,
  onSubmit,
}: AddWebhookRouteDialogProps): React.JSX.Element {
  const idPrefix = useId();
  const patternId = `${idPrefix}-pattern`;
  const semanticId = `${idPrefix}-semantic`;
  const dispatchId = `${idPrefix}-dispatch`;
  const targetId = `${idPrefix}-target`;
  const corrId = `${idPrefix}-corr`;

  const [eventPattern, setEventPattern] = useState(DEFAULT_EVENT_PATTERN);
  const [semantic, setSemantic] = useState<WebhookPayloadSemanticValue>(
    WebhookPayloadSemantic.COMMAND,
  );
  const [dispatchMode, setDispatchMode] = useState<WebhookDispatchModeValue>(
    WebhookDispatchMode.START_WORKFLOW,
  );
  const [targetRef, setTargetRef] = useState(DEFAULT_WORKFLOW_TARGET);
  const [correlationKeyPath, setCorrelationKeyPath] = useState('');
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) {
      setEventPattern(DEFAULT_EVENT_PATTERN);
      setSemantic(WebhookPayloadSemantic.COMMAND);
      setDispatchMode(WebhookDispatchMode.START_WORKFLOW);
      setTargetRef(DEFAULT_WORKFLOW_TARGET);
      setCorrelationKeyPath('');
      setError(null);
    }
  }, [endpointName, open]);

  const handleOpenChange = (next: boolean): void => {
    if (!next && isPending) return;
    onOpenChange(next);
  };

  const handleSemanticChange = (next: WebhookPayloadSemanticValue): void => {
    setSemantic(next);
    setError(null);
    if (next === WebhookPayloadSemantic.DATA) {
      setDispatchMode(WebhookDispatchMode.SYNC_ENTITY);
      setCorrelationKeyPath('');
      setTargetRef(entities[0]?.id ?? '');
    } else {
      setDispatchMode(WebhookDispatchMode.START_WORKFLOW);
      setTargetRef(DEFAULT_WORKFLOW_TARGET);
    }
  };

  const handleDispatchModeChange = (next: WebhookDispatchModeValue): void => {
    setDispatchMode(next);
    setError(null);
    if (next === WebhookDispatchMode.SIGNAL_WORKFLOW && !correlationKeyPath.trim()) {
      setCorrelationKeyPath(DEFAULT_SIGNAL_CORRELATION_PATH);
    } else if (
      next === WebhookDispatchMode.START_WORKFLOW &&
      correlationKeyPath === DEFAULT_SIGNAL_CORRELATION_PATH
    ) {
      setCorrelationKeyPath('');
    }
  };

  const handleSubmit = async (e: React.FormEvent): Promise<void> => {
    e.preventDefault();
    setError(null);
    if (!eventPattern.trim() || !targetRef.trim()) {
      setError('Event pattern and target workflow/entity are required.');
      return;
    }
    const cleanPath = correlationKeyPath.trim();
    if (dispatchMode === WebhookDispatchMode.SIGNAL_WORKFLOW && !cleanPath) {
      setError('Signal Workflow routes require a dot-notation correlation key path.');
      return;
    }
    if (cleanPath && !CORRELATION_KEY_PATH_RE.test(cleanPath)) {
      setError('Correlation key path must use dot notation (e.g. hes_command_id or body.batch_id).');
      return;
    }
    const ok = await onSubmit({
      eventPattern: eventPattern.trim(),
      payloadSemantic: semantic,
      dispatchMode,
      targetRef: targetRef.trim(),
      correlationKeyPath: cleanPath || null,
      priority: 50,
      isActive: true,
    });
    if (ok) onOpenChange(false);
  };

  return (
    <Dialog open={open} onOpenChange={handleOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>Add Inbound Event Route</DialogTitle>
          <DialogDescription>
            Map an inbound event pattern on &ldquo;{endpointName}&rdquo; to a DATA entity sync or
            COMMAND Temporal workflow.
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={(e) => void handleSubmit(e)} className="space-y-4">
          <div className="space-y-1.5">
            <Label htmlFor={patternId}>Event Pattern</Label>
            <Input
              id={patternId}
              value={eventPattern}
              placeholder="mdm.remote_disconnect.requested"
              onChange={(e) => setEventPattern(e.target.value)}
            />
          </div>
          <div className="grid grid-cols-2 gap-3">
            <div className="space-y-1.5">
              <Label htmlFor={semanticId}>Payload Kind</Label>
              <Select
                value={semantic}
                onValueChange={(v) => handleSemanticChange(v as WebhookPayloadSemanticValue)}
              >
                <SelectTrigger id={semanticId}>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={WebhookPayloadSemantic.COMMAND}>COMMAND</SelectItem>
                  <SelectItem value={WebhookPayloadSemantic.DATA}>DATA</SelectItem>
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor={dispatchId}>Dispatch Mode</Label>
              <Select
                value={dispatchMode}
                disabled={semantic === WebhookPayloadSemantic.DATA}
                onValueChange={(v) => handleDispatchModeChange(v as WebhookDispatchModeValue)}
              >
                <SelectTrigger id={dispatchId}>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {semantic === WebhookPayloadSemantic.DATA ? (
                    <SelectItem value={WebhookDispatchMode.SYNC_ENTITY}>Sync Entity</SelectItem>
                  ) : (
                    <>
                      <SelectItem value={WebhookDispatchMode.START_WORKFLOW}>
                        Start Workflow
                      </SelectItem>
                      <SelectItem value={WebhookDispatchMode.SIGNAL_WORKFLOW}>
                        Signal Workflow
                      </SelectItem>
                    </>
                  )}
                </SelectContent>
              </Select>
            </div>
          </div>
          <div className="space-y-1.5">
            <Label htmlFor={targetId}>
              {semantic === WebhookPayloadSemantic.DATA
                ? 'Target Subscribed Entity'
                : 'Target Workflow / Signal'}
            </Label>
            {semantic === WebhookPayloadSemantic.DATA && entities.length > 0 ? (
              <Select value={targetRef} onValueChange={setTargetRef}>
                <SelectTrigger id={targetId}>
                  <SelectValue placeholder="Choose subscribed entity" />
                </SelectTrigger>
                <SelectContent>
                  {entities.map((ent) => (
                    <SelectItem key={ent.id} value={ent.id}>
                      {ent.sourceEntityName} ({ent.canonicalEntityType})
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            ) : (
              <Input
                id={targetId}
                value={targetRef}
                placeholder={
                  semantic === WebhookPayloadSemantic.DATA
                    ? 'Enter subscribed entity ID (e.g. ent_service_orders)'
                    : DEFAULT_WORKFLOW_TARGET
                }
                onChange={(e) => setTargetRef(e.target.value)}
              />
            )}
          </div>
          {semantic === WebhookPayloadSemantic.COMMAND ? (
            <div className="space-y-1.5">
              <Label htmlFor={corrId}>
                Correlation Key Path{' '}
                {dispatchMode === WebhookDispatchMode.SIGNAL_WORKFLOW ? '(Required)' : '(Optional)'}
              </Label>
              <Input
                id={corrId}
                value={correlationKeyPath}
                placeholder={DEFAULT_SIGNAL_CORRELATION_PATH}
                onChange={(e) => setCorrelationKeyPath(e.target.value)}
              />
            </div>
          ) : null}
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
              {isPending ? 'Adding...' : 'Add Route'}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
