import {
  Button,
  RadioGroup,
  RadioGroupItem,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@integrena/ui';
import React, { useEffect, useState } from 'react';
import { useSaveConnectionEntities } from '../../../application';
import {
  type ConnectionEntityConfig,
  SyncFromWindow,
  SyncMode,
  type SyncModeValue,
  SyncStrategy,
} from '../../../domain';
import {
  ApiProblemBanner,
  parseScheduleToDraft,
  type ScheduleDraft,
  serializeScheduleDraft,
  SyncSchedulePicker,
} from '../../shared';

export interface OngoingSyncSheetProps {
  readonly connectionId: string;
  readonly entity: ConnectionEntityConfig | null;
  readonly onClose: () => void;
}

interface DeliveryModeCardProps {
  readonly id: string;
  readonly value: SyncModeValue;
  readonly selected: boolean;
  readonly title: string;
  readonly description: string;
  readonly children?: React.ReactNode;
}

function DeliveryModeCard({
  id,
  value,
  selected,
  title,
  description,
  children,
}: DeliveryModeCardProps): React.JSX.Element {
  return (
    <div
      className={`min-w-0 overflow-hidden rounded-lg border p-4 transition-colors ${
        selected ? 'border-primary/60 bg-primary/5' : 'border-border bg-card hover:bg-muted/30'
      }`}
    >
      <label htmlFor={id} className="flex min-w-0 cursor-pointer items-start gap-3">
        <RadioGroupItem id={id} value={value} className="mt-0.5 shrink-0" />
        <div className="min-w-0 flex-1">
          <span className="block text-sm font-medium text-foreground">{title}</span>
          <span className="block text-xs text-muted-foreground">{description}</span>
        </div>
      </label>
      {selected && children ? (
        <div className="mt-4 min-w-0 border-t border-border/60 pt-4 pl-6">{children}</div>
      ) : null}
    </div>
  );
}

export function OngoingSyncSheet({
  connectionId,
  entity,
  onClose,
}: OngoingSyncSheetProps): React.JSX.Element {
  const saveEntitiesMutation = useSaveConnectionEntities();
  const { reset: resetSave } = saveEntitiesMutation;
  const [syncMode, setSyncMode] = useState<SyncModeValue>(SyncMode.SCHEDULED);
  const [scheduleDraft, setScheduleDraft] = useState<ScheduleDraft>(() =>
    parseScheduleToDraft('15m'),
  );
  const [validationError, setValidationError] = useState<string | null>(null);

  useEffect(() => {
    if (!entity) return;
    resetSave();
    setSyncMode(entity.syncMode === SyncMode.MANUAL ? SyncMode.SCHEDULED : entity.syncMode);
    setScheduleDraft(parseScheduleToDraft(entity.scheduleInterval));
    setValidationError(null);
  }, [entity, resetSave]);

  const handleClose = (): void => {
    if (saveEntitiesMutation.isPending) return;
    resetSave();
    setValidationError(null);
    onClose();
  };

  const handleSave = async (): Promise<void> => {
    if (!entity) return;
    let resolvedScheduleInterval: string | null = null;
    if (syncMode === SyncMode.SCHEDULED) {
      const parsed = serializeScheduleDraft(scheduleDraft);
      if (!parsed.ok) {
        setValidationError(parsed.error);
        return;
      }
      resolvedScheduleInterval = parsed.value;
    }
    setValidationError(null);
    resetSave();
    const res = await saveEntitiesMutation.mutateAsync({
      connectionId,
      entities: [
        {
          sourceEntityName: entity.sourceEntityName,
          canonicalEntityType: entity.canonicalEntityType,
          isEnabled: entity.isEnabled,
          syncMode,
          syncStrategy: SyncStrategy.INCREMENTAL,
          syncFrom: entity.syncFrom,
          syncFromAtUtc: entity.syncFrom === SyncFromWindow.CUSTOM ? entity.syncFromAtUtc : null,
          scheduleInterval: resolvedScheduleInterval,
          entitySchema: entity.entitySchema,
        },
      ],
    });
    if (res.ok) onClose();
  };

  return (
    <Sheet open={entity !== null} onOpenChange={(open) => { if (!open) handleClose(); }}>
      <SheetContent
        side="right"
        className="flex w-full flex-col gap-0 p-0 sm:max-w-xl"
        onEscapeKeyDown={(e) => { if (saveEntitiesMutation.isPending) e.preventDefault(); }}
        onPointerDownOutside={(e) => { if (saveEntitiesMutation.isPending) e.preventDefault(); }}
      >
        <SheetHeader className="border-b border-border px-6 py-4 pr-12 text-left">
          <SheetTitle>Ongoing Sync — {entity?.sourceEntityName}</SheetTitle>
          <SheetDescription>
            Choose how new and updated records stay in sync after the initial backfill.
          </SheetDescription>
        </SheetHeader>
        <div className="scrollbar-thin min-w-0 flex-1 space-y-5 overflow-y-auto px-6 py-5">
          <ApiProblemBanner
            problem={
              saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
                ? saveEntitiesMutation.data.error
                : null
            }
          />
          <fieldset className="min-w-0 space-y-3">
            <legend className="text-xs font-medium text-muted-foreground">Delivery Mode</legend>
            <RadioGroup
              value={syncMode}
              disabled={saveEntitiesMutation.isPending}
              onValueChange={(value) => {
                const next = Object.values(SyncMode).find((item) => item === value);
                if (next) {
                  setSyncMode(next);
                  setValidationError(null);
                }
              }}
              className="space-y-3"
            >
              <DeliveryModeCard
                id="ongoing-sync-mode-scheduled"
                value={SyncMode.SCHEDULED}
                selected={syncMode === SyncMode.SCHEDULED}
                title="Scheduled Pull"
                description="Automatically fetch incremental changes on a preset interval, custom interval, or 5-field UTC cron schedule."
              >
                <SyncSchedulePicker
                  idPrefix="ongoing-drawer-schedule"
                  draft={scheduleDraft}
                  disabled={saveEntitiesMutation.isPending}
                  error={validationError}
                  onChange={(next) => {
                    setScheduleDraft(next);
                    setValidationError(null);
                  }}
                />
              </DeliveryModeCard>

              <DeliveryModeCard
                id="ongoing-sync-mode-webhook"
                value={SyncMode.WEBHOOK}
                selected={syncMode === SyncMode.WEBHOOK}
                title="Real-Time Webhook"
                description="Receive instant HMAC-signed push updates when upstream records change."
              >
                <div className="space-y-2">
                  <p className="text-xs text-muted-foreground">
                    Delivered via your Unified Inbound Webhook Endpoint (
                    <code className="font-mono text-foreground">/api/v1/ingress/&lt;slug&gt;</code>
                    ) with a <span className="font-medium text-foreground">DATA</span> route
                    targeting this entity.
                  </p>
                  {validationError ? (
                    <p className="text-xs font-medium text-destructive">{validationError}</p>
                  ) : null}
                </div>
              </DeliveryModeCard>

              <DeliveryModeCard
                id="ongoing-sync-mode-manual"
                value={SyncMode.MANUAL}
                selected={syncMode === SyncMode.MANUAL}
                title="Manual Only"
                description="No automatic background sync. Trigger incremental syncs manually when needed."
              />
            </RadioGroup>
          </fieldset>
        </div>
        <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3">
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={saveEntitiesMutation.isPending}
            onClick={handleClose}
          >
            Cancel
          </Button>
          <Button
            type="button"
            size="sm"
            disabled={saveEntitiesMutation.isPending}
            onClick={() => void handleSave()}
          >
            {saveEntitiesMutation.isPending ? 'Saving...' : 'Save Ongoing Sync'}
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
}
