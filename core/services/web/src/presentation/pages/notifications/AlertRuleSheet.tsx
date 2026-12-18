import {
  Button,
  FormGrid,
  FormRow,
  FormSection,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
  Switch,
} from '@integrena/ui';
import React, { useEffect, useId, useState } from 'react';
import { useUpsertNotificationRoute } from '../../../application';
import { NotificationChannel, type NotificationRouteItem } from '../../../domain';
import { ApiProblemBanner } from '../../shared';
import {
  type AlertRuleDraft,
  CHANNEL_VALUES,
  createInitialAlertRuleDraft,
  SEVERITY_VALUES,
  validateAndBuildRouteCommand,
} from './alert-rule-validation';
import { AlertRuleTransportSection } from './AlertRuleTransportSection';
import { ALERT_RULE_CHANNEL_OPTIONS } from './notification-constants';

export interface AlertRuleSheetProps {
  readonly open: boolean;
  readonly editingRoute: NotificationRouteItem | null;
  readonly onOpenChange: (open: boolean) => void;
}

export function AlertRuleSheet({
  open,
  editingRoute,
  onOpenChange,
}: AlertRuleSheetProps): React.JSX.Element {
  const upsertRoute = useUpsertNotificationRoute();
  const { reset: resetUpsertRoute } = upsertRoute;

  const ruleChannelSelectId = useId();
  const ruleSeveritySelectId = useId();
  const ruleNonSuppressibleId = useId();
  const ruleEnabledId = useId();

  const [draft, setDraft] = useState<AlertRuleDraft>(() =>
    createInitialAlertRuleDraft(editingRoute),
  );
  const [validationError, setValidationError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) return;
    resetUpsertRoute();
    setValidationError(null);
    setDraft(createInitialAlertRuleDraft(editingRoute));
  }, [editingRoute, open, resetUpsertRoute]);

  const patchDraft = (patch: Partial<AlertRuleDraft>): void => {
    setDraft((prev) => ({ ...prev, ...patch }));
  };

  const handleSave = async (): Promise<void> => {
    resetUpsertRoute();
    const validated = validateAndBuildRouteCommand(draft, editingRoute);
    if (!validated.ok) {
      setValidationError(validated.error);
      return;
    }
    setValidationError(null);
    try {
      const res = await upsertRoute.mutateAsync(validated.command);
      if (res.ok) onOpenChange(false);
    } catch (error) {
      setValidationError(error instanceof Error ? error.message : 'Unable to save alert rule.');
    }
  };

  const ruleProblem = upsertRoute.data && !upsertRoute.data.ok ? upsertRoute.data.error : null;

  return (
    <Sheet
      open={open}
      onOpenChange={(next) => {
        if (!next && upsertRoute.isPending) return;
        onOpenChange(next);
      }}
    >
      <SheetContent side="right" className="flex w-full flex-col p-0 sm:max-w-2xl">
        <SheetHeader className="border-b border-border px-6 py-4">
          <SheetTitle>{editingRoute ? 'Edit Alert Rule' : 'Add Alert Rule'}</SheetTitle>
          <SheetDescription>
            Route operational events to Cockpit Inbox, Local Dev Sink, Email (SMTP), Signed
            Webhooks, Slack, Teams, or PagerDuty.
          </SheetDescription>
        </SheetHeader>

        <div className="scrollbar-thin flex-1 space-y-5 overflow-y-auto px-6 py-5">
          <ApiProblemBanner problem={ruleProblem} titlePrefix="Unable to Save Alert Rule" />
          {validationError ? (
            <div
              role="alert"
              className="rounded-md border border-status-critical-border bg-status-critical-bg px-3 py-2 text-xs font-medium text-status-critical-fg"
            >
              {validationError}
            </div>
          ) : null}

          <FormSection title="Matching & Delivery Channel">
            <FormGrid>
              <FormRow label="Rule Name" htmlFor="rule-name" required>
                <Input
                  id="rule-name"
                  value={draft.name}
                  onChange={(e) => patchDraft({ name: e.target.value })}
                  placeholder="e.g. Feeder Outage PagerDuty Escalation"
                />
              </FormRow>
              <FormRow label="Event Type" htmlFor="rule-event-type" required>
                <Input
                  id="rule-event-type"
                  value={draft.eventType}
                  onChange={(e) => patchDraft({ eventType: e.target.value })}
                  placeholder="energy.outage.escalated"
                  className="font-mono"
                />
              </FormRow>
              <FormRow label="Channel" htmlFor={ruleChannelSelectId} required>
                <Select
                  value={draft.channel}
                  onValueChange={(v) => {
                    const parsed = CHANNEL_VALUES.find((c) => c === v);
                    if (parsed) {
                      patchDraft({
                        channel: parsed,
                        ...(parsed === NotificationChannel.IN_APP ||
                        parsed === NotificationChannel.LOCAL_SINK
                          ? { secretRef: '' }
                          : {}),
                      });
                    }
                  }}
                >
                  <SelectTrigger id={ruleChannelSelectId} aria-label="Alert rule channel">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {ALERT_RULE_CHANNEL_OPTIONS.map((opt) => (
                      <SelectItem key={opt.value} value={opt.value}>
                        {opt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </FormRow>
              <FormRow label="Min Severity" htmlFor={ruleSeveritySelectId} required>
                <Select
                  value={draft.severity}
                  onValueChange={(v) => {
                    const parsed = SEVERITY_VALUES.find((s) => s === v);
                    if (parsed) patchDraft({ severity: parsed });
                  }}
                >
                  <SelectTrigger id={ruleSeveritySelectId} aria-label="Alert rule minimum severity">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {SEVERITY_VALUES.map((sev) => (
                      <SelectItem key={sev} value={sev}>
                        {sev}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </FormRow>
              <FormRow label="Target Audiences (comma-separated)" htmlFor="rule-audiences">
                <Input
                  id="rule-audiences"
                  value={draft.audiences}
                  onChange={(e) => patchDraft({ audiences: e.target.value })}
                  placeholder="*, role_ops_operator"
                />
              </FormRow>
              <FormRow label="Burst Cooldown (seconds)" htmlFor="rule-cooldown">
                <Input
                  id="rule-cooldown"
                  type="number"
                  min={0}
                  max={86400}
                  value={draft.cooldown}
                  onChange={(e) => patchDraft({ cooldown: e.target.value })}
                />
              </FormRow>
            </FormGrid>
          </FormSection>

          <AlertRuleTransportSection draft={draft} onChange={patchDraft} />

          <FormSection title="Policy Controls">
            <div className="flex flex-wrap items-center gap-6">
              <div className="flex items-center gap-2">
                <Switch id={ruleEnabledId} checked={draft.enabled} onCheckedChange={(checked) => patchDraft({ enabled: checked })} />
                <Label htmlFor={ruleEnabledId} className="cursor-pointer text-xs font-normal">Rule enabled</Label>
              </div>
              <div className="flex items-center gap-2">
                <Switch id={ruleNonSuppressibleId} checked={draft.nonSuppressible} onCheckedChange={(checked) => patchDraft({ nonSuppressible: checked })} />
                <Label htmlFor={ruleNonSuppressibleId} className="cursor-pointer text-xs font-normal">
                  Non-Suppressible (safety-critical — operators cannot mute)
                </Label>
              </div>
            </div>
          </FormSection>
        </div>

        <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3">
          <Button type="button" variant="outline" disabled={upsertRoute.isPending} onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button type="button" disabled={upsertRoute.isPending} onClick={() => void handleSave()}>
            {upsertRoute.isPending ? 'Saving…' : editingRoute ? 'Save Rule Changes' : 'Create Alert Rule'}
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
}
