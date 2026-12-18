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
  Switch,
} from '@integrena/ui';
import React from 'react';
import {
  type ConnectionEntityConfig,
  SyncFromWindow,
  SyncMode,
  SyncStrategy,
} from '../../../../domain';
import { ApiProblemBanner, SyncSchedulePicker } from '../../../shared';
import { hasCompletedInitialSync, SYNC_FROM_LABELS } from '../entity-sync-helpers';
import { useEntitySettingsForm } from './use-entity-settings-form';

export interface EntitySyncConfigFormProps {
  readonly connectionId: string;
  readonly entity: ConnectionEntityConfig;
  readonly canOperate: boolean;
  readonly onDetailMutated: () => void;
}

export function EntitySyncConfigForm({
  connectionId,
  entity,
  canOperate,
  onDetailMutated,
}: EntitySyncConfigFormProps): React.JSX.Element {
  const form = useEntitySettingsForm(connectionId, entity, onDetailMutated);
  const initialLoaded = hasCompletedInitialSync(entity);
  const disabled = !canOperate || form.saveEntitiesMutation.isPending;

  return (
    <>
      <ApiProblemBanner
        problem={
          form.saveEntitiesMutation.data && !form.saveEntitiesMutation.data.ok
            ? form.saveEntitiesMutation.data.error
            : null
        }
        onRetry={() => form.saveEntitiesMutation.reset()}
      />

      <form onSubmit={(e) => void form.handleSaveSettings(e)} className="space-y-6">
        <FormSection
          title="1. Initial Load (Historical Backfill)"
          description={
            initialLoaded
              ? 'Initial backfill is complete. Ongoing pulls continue from the saved checkpoint cursor; use Reset & Re-backfill below to re-run from a new start date.'
              : 'Choose how much historical data to pull on the first sync.'
          }
        >
          <FormGrid>
            <FormRow label="Initial Load Window" htmlFor="entity-sync-from">
              <Select
                value={form.draftSyncFrom}
                disabled={disabled || initialLoaded}
                onValueChange={(v) => {
                  const next = Object.values(SyncFromWindow).find((item) => item === v);
                  if (next) form.setDraftSyncFrom(next);
                }}
              >
                <SelectTrigger id="entity-sync-from">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {Object.values(SyncFromWindow).map((val) => (
                    <SelectItem key={val} value={val}>
                      {SYNC_FROM_LABELS[val]}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </FormRow>
            {form.draftSyncFrom === SyncFromWindow.CUSTOM ? (
              <FormRow label="Backfill Start (UTC)" htmlFor="entity-sync-from-utc" required>
                <Input
                  id="entity-sync-from-utc"
                  type="datetime-local"
                  value={form.draftSyncFromAtUtc}
                  disabled={disabled || initialLoaded}
                  onChange={(e) => form.setDraftSyncFromAtUtc(e.target.value)}
                  className="font-mono"
                  required
                />
              </FormRow>
            ) : null}
          </FormGrid>
        </FormSection>

        <FormSection
          title="2. Ongoing Sync (New Data)"
          description="Choose how new or updated records arrive after the initial load."
          footer={
            canOperate ? (
              <Button
                type="submit"
                size="sm"
                disabled={!form.settingsDirty || form.saveEntitiesMutation.isPending}
              >
                {form.saveEntitiesMutation.isPending ? 'Saving...' : 'Save Settings'}
              </Button>
            ) : undefined
          }
        >
          <FormGrid>
            <FormRow label="Delivery Mode" htmlFor="entity-sync-mode">
              <Select
                value={form.draftSyncMode}
                disabled={disabled}
                onValueChange={(v) => {
                  const next = Object.values(SyncMode).find((item) => item === v);
                  if (next) form.setDraftSyncMode(next);
                }}
              >
                <SelectTrigger id="entity-sync-mode">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={SyncMode.MANUAL}>Manual (On-Demand)</SelectItem>
                  <SelectItem value={SyncMode.SCHEDULED}>Scheduled Pull</SelectItem>
                  <SelectItem value={SyncMode.WEBHOOK}>Real-Time Webhook (Push)</SelectItem>
                </SelectContent>
              </Select>
            </FormRow>
            {form.draftSyncMode === SyncMode.SCHEDULED ? (
              <>
                <FormRow label="Pull Schedule" span={2}>
                  <SyncSchedulePicker
                    idPrefix="entity-settings-schedule"
                    draft={form.draftSchedule}
                    disabled={disabled}
                    error={form.draftScheduleError}
                    onChange={form.setDraftSchedule}
                  />
                </FormRow>
                <FormRow
                  label="Pull Mode"
                  htmlFor="entity-strategy"
                  description="Use Incremental (default). Only select Full Refresh if the upstream system has no cursor or updated_at timestamp."
                >
                  <Select
                    value={form.draftStrategy}
                    disabled={disabled}
                    onValueChange={(v) => {
                      const next = Object.values(SyncStrategy).find((item) => item === v);
                      if (next) form.setDraftStrategy(next);
                    }}
                  >
                    <SelectTrigger id="entity-strategy">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value={SyncStrategy.INCREMENTAL}>Incremental (Cursor)</SelectItem>
                      <SelectItem value={SyncStrategy.FULL_REFRESH}>Full Refresh (Legacy)</SelectItem>
                    </SelectContent>
                  </Select>
                </FormRow>
              </>
            ) : null}
            {form.draftSyncMode === SyncMode.WEBHOOK ? (
              <p className="text-xs text-muted-foreground sm:col-span-2">
                Webhook pushes are verified and routed via your Unified Inbound Webhook Endpoint (
                <code className="font-mono">/api/v1/ingress/&lt;slug&gt;</code>).
              </p>
            ) : null}
            <div className="flex items-center gap-3 pt-2">
              <Switch
                id="entity-enabled-switch"
                checked={form.draftEnabled}
                disabled={disabled}
                onCheckedChange={(checked) => form.setDraftEnabled(Boolean(checked))}
              />
              <Label htmlFor="entity-enabled-switch" className="cursor-pointer text-sm">
                Entity sync enabled
              </Label>
            </div>
          </FormGrid>
        </FormSection>
      </form>
    </>
  );
}
