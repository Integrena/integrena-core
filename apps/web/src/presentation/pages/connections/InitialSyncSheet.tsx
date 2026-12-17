import {
  type ApiProblem,
  Button,
  Input,
  Label,
  RadioGroup,
  RadioGroupItem,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@integrena/ui';
import { Loader2, Play } from 'lucide-react';
import React, { useEffect, useState } from 'react';
import { useSaveConnectionEntities } from '../../../application';
import {
  type ConnectionEntityConfig,
  SyncFromWindow,
  type SyncFromWindowValue,
  SyncMode,
  SyncStrategy,
  type SyncStrategyValue,
} from '../../../domain';
import { ApiProblemBanner } from '../../shared';
import { INITIAL_SYNC_WINDOW_OPTIONS, parseCustomUtcInput } from './entity-sync-helpers';

export interface InitialSyncSheetProps {
  readonly connectionId: string;
  readonly entity: ConnectionEntityConfig | null;
  readonly syncProblem: ApiProblem | null;
  readonly onTriggerSync: (
    entity: ConnectionEntityConfig,
    strategyOverride?: SyncStrategyValue,
  ) => Promise<boolean>;
  readonly onClose: () => void;
}

export function InitialSyncSheet({
  connectionId,
  entity,
  syncProblem,
  onTriggerSync,
  onClose,
}: InitialSyncSheetProps): React.JSX.Element {
  const saveEntitiesMutation = useSaveConnectionEntities();
  const { reset: resetSave } = saveEntitiesMutation;
  const [syncFrom, setSyncFrom] = useState<SyncFromWindowValue>(SyncFromWindow.ALL);
  const [customUtc, setCustomUtc] = useState('');
  const [validationError, setValidationError] = useState<string | null>(null);
  const [isStarting, setIsStarting] = useState(false);

  useEffect(() => {
    if (!entity) return;
    resetSave();
    setSyncFrom(entity.syncFrom);
    setCustomUtc(entity.syncFromAtUtc ? entity.syncFromAtUtc.slice(0, 16) : '');
    setValidationError(null);
  }, [entity, resetSave]);

  const busy = isStarting || saveEntitiesMutation.isPending;

  const handleClose = (): void => {
    if (busy) return;
    resetSave();
    setValidationError(null);
    onClose();
  };

  const handleStart = async (): Promise<void> => {
    if (!entity || isStarting) return;
    const parsed = parseCustomUtcInput(syncFrom, customUtc);
    if (!parsed.ok) {
      setValidationError(parsed.error);
      return;
    }
    setValidationError(null);
    resetSave();
    setIsStarting(true);
    try {
      const saveRes = await saveEntitiesMutation.mutateAsync({
        connectionId,
        entities: [
          {
            sourceEntityName: entity.sourceEntityName,
            canonicalEntityType: entity.canonicalEntityType,
            isEnabled: true,
            syncMode: SyncMode.MANUAL,
            syncStrategy: SyncStrategy.INCREMENTAL,
            syncFrom,
            syncFromAtUtc: parsed.iso,
            scheduleInterval: null,
            entitySchema: entity.entitySchema,
          },
        ],
      });
      if (!saveRes.ok) return;
      const started = await onTriggerSync(entity, SyncStrategy.INCREMENTAL);
      if (started) onClose();
    } finally {
      setIsStarting(false);
    }
  };

  const problem =
    (saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
      ? saveEntitiesMutation.data.error
      : null) ?? syncProblem;

  return (
    <Sheet open={entity !== null} onOpenChange={(open) => { if (!open) handleClose(); }}>
      <SheetContent
        side="right"
        className="flex w-full flex-col gap-0 p-0 sm:max-w-xl"
        onEscapeKeyDown={(e) => { if (busy) e.preventDefault(); }}
        onPointerDownOutside={(e) => { if (busy) e.preventDefault(); }}
      >
        <SheetHeader className="border-b border-border px-6 py-4 pr-12 text-left">
          <SheetTitle>Initial Sync — {entity?.sourceEntityName}</SheetTitle>
          <SheetDescription>
            Choose how much historical data to backfill first. Once complete, this entity moves
            automatically to Ongoing Sync where you can configure schedules or webhooks.
          </SheetDescription>
        </SheetHeader>
        <div className="scrollbar-thin min-w-0 flex-1 space-y-5 overflow-y-auto px-6 py-5">
          <ApiProblemBanner problem={problem} />
          <fieldset className="min-w-0 space-y-2.5">
            <legend className="text-xs font-medium text-muted-foreground">
              Historical Backfill Window
            </legend>
            <RadioGroup
              value={syncFrom}
              disabled={busy}
              onValueChange={(value) => {
                const next = Object.values(SyncFromWindow).find((item) => item === value);
                if (next) {
                  setSyncFrom(next);
                  setValidationError(null);
                }
              }}
              className="space-y-2"
            >
              {INITIAL_SYNC_WINDOW_OPTIONS.map((opt) => {
                const selected = syncFrom === opt.value;
                const radioId = `initial-sync-window-${opt.value}`;
                return (
                  <label
                    key={opt.value}
                    htmlFor={radioId}
                    className={`flex min-w-0 cursor-pointer items-start gap-3 rounded-lg border p-3.5 transition-colors ${
                      selected
                        ? 'border-primary/60 bg-primary/5'
                        : 'border-border bg-card hover:bg-muted/30'
                    }`}
                  >
                    <RadioGroupItem id={radioId} value={opt.value} className="mt-0.5 shrink-0" />
                    <div className="min-w-0 flex-1">
                      <span className="block text-sm font-medium text-foreground">{opt.label}</span>
                      <span className="block text-xs text-muted-foreground">{opt.description}</span>
                    </div>
                  </label>
                );
              })}
            </RadioGroup>
          </fieldset>

          {syncFrom === SyncFromWindow.CUSTOM ? (
            <div className="space-y-1.5">
              <Label htmlFor="initial-sync-custom-utc">Start Date &amp; Time (UTC)</Label>
              <Input
                id="initial-sync-custom-utc"
                type="datetime-local"
                className="font-mono"
                value={customUtc}
                onChange={(e) => {
                  setCustomUtc(e.target.value);
                  setValidationError(null);
                }}
              />
              {validationError ? (
                <p className="text-xs font-medium text-destructive">{validationError}</p>
              ) : null}
            </div>
          ) : null}
        </div>
        <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3">
          <Button type="button" variant="outline" size="sm" disabled={busy} onClick={handleClose}>
            Cancel
          </Button>
          <Button
            type="button"
            size="sm"
            disabled={busy}
            onClick={() => void handleStart()}
            className="gap-1.5"
          >
            {isStarting ? (
              <Loader2 aria-hidden="true" className="h-3.5 w-3.5 animate-spin" />
            ) : (
              <Play aria-hidden="true" className="h-3.5 w-3.5" />
            )}
            <span>{isStarting ? 'Starting...' : 'Start Initial Sync'}</span>
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
}
