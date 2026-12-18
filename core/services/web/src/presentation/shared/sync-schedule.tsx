import {
  formatLocalTime,
  formatLocalTimestamp,
  Input,
  Label,
  SegmentedControl,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import React from 'react';
import { type ConnectionEntityConfig, SyncMode } from '../../domain';

export type ScheduleInputMode = 'preset' | 'custom_interval' | 'cron';
export type CustomIntervalUnit = 'm' | 'h' | 'd';

export interface ScheduleDraft {
  readonly mode: ScheduleInputMode;
  readonly preset: string;
  readonly customAmount: string;
  readonly customUnit: CustomIntervalUnit;
  readonly cronExpression: string;
}

export const SCHEDULE_PRESET_OPTIONS: readonly {
  readonly value: string;
  readonly label: string;
  readonly badgeLabel: string;
}[] = [
  { value: '5m', label: 'Every 5 minutes', badgeLabel: 'Every 5m' },
  { value: '15m', label: 'Every 15 minutes', badgeLabel: 'Every 15m' },
  { value: '1h', label: 'Hourly', badgeLabel: 'Hourly' },
  { value: '6h', label: 'Every 6 hours', badgeLabel: 'Every 6h' },
  { value: '24h', label: 'Daily', badgeLabel: 'Daily' },
];

const CUSTOM_UNIT_OPTIONS: readonly { readonly value: CustomIntervalUnit; readonly label: string }[] =
  [
    { value: 'm', label: 'Minutes' },
    { value: 'h', label: 'Hours' },
    { value: 'd', label: 'Days' },
  ];

const SIMPLE_INTERVAL_RE = /^([1-9][0-9]*)([mhd])$/;
const CRON_FIELD_RE = /^(\*|\d+(-\d+)?)(?:\/(\d+))?(?:,(\*|\d+(-\d+)?)(?:\/(\d+))?)*$/;
const CRON_BOUNDS: readonly (readonly [number, number])[] = [
  [0, 59], // minute
  [0, 23], // hour
  [1, 31], // day of month
  [1, 12], // month
  [0, 7], // day of week
];

function isValidCronField(token: string, minVal: number, maxVal: number): boolean {
  if (!CRON_FIELD_RE.test(token)) {
    return false;
  }
  for (const part of token.split(',')) {
    const [base, step] = part.split('/');
    if (step !== undefined) {
      const stepNum = Number.parseInt(step, 10);
      if (Number.isNaN(stepNum) || stepNum <= 0) {
        return false;
      }
    }
    if (!base || base === '*') {
      continue;
    }
    const bounds = base.split('-').map((n) => Number.parseInt(n, 10));
    if (bounds.some((n) => Number.isNaN(n) || n < minVal || n > maxVal)) {
      return false;
    }
    const startBound = bounds[0];
    const endBound = bounds[1];
    if (bounds.length === 2 && startBound !== undefined && endBound !== undefined && startBound > endBound) {
      return false;
    }
  }
  return true;
}

export function isValidCronExpression(raw: string): boolean {
  const parts = raw.trim().split(/\s+/);
  if (parts.length !== CRON_BOUNDS.length) {
    return false;
  }
  return parts.every((token, index) => {
    const range = CRON_BOUNDS[index];
    if (!range) return false;
    return isValidCronField(token, range[0], range[1]);
  });
}

function isCustomIntervalUnit(raw: string): raw is CustomIntervalUnit {
  return raw === 'm' || raw === 'h' || raw === 'd';
}

export function parseScheduleToDraft(interval: string | null | undefined): ScheduleDraft {
  const cleaned = (interval ?? '').trim();
  const base: ScheduleDraft = {
    mode: 'preset',
    preset: '15m',
    customAmount: '30',
    customUnit: 'm',
    cronExpression: '0 2 * * *',
  };
  if (!cleaned) {
    return base;
  }
  const lower = cleaned.toLowerCase();
  const presetMatch = SCHEDULE_PRESET_OPTIONS.find((opt) => opt.value === lower);
  if (presetMatch) {
    return { ...base, mode: 'preset', preset: presetMatch.value };
  }
  const intervalMatch = SIMPLE_INTERVAL_RE.exec(lower);
  const amountStr = intervalMatch?.[1];
  const unitStr = intervalMatch?.[2];
  if (amountStr && unitStr && isCustomIntervalUnit(unitStr)) {
    return {
      ...base,
      mode: 'custom_interval',
      customAmount: amountStr,
      customUnit: unitStr,
    };
  }
  return {
    ...base,
    mode: 'cron',
    cronExpression: cleaned,
  };
}

export function serializeScheduleDraft(
  draft: ScheduleDraft,
): { readonly ok: true; readonly value: string } | { readonly ok: false; readonly error: string } {
  if (draft.mode === 'preset') {
    return { ok: true, value: draft.preset };
  }
  if (draft.mode === 'custom_interval') {
    const trimmed = draft.customAmount.trim();
    if (!/^[1-9][0-9]*$/.test(trimmed)) {
      return { ok: false, error: 'Enter a whole number of 1 or more.' };
    }
    const amount = Number.parseInt(trimmed, 10);
    if (amount > 9999) {
      return { ok: false, error: 'Interval value must be 9999 or less.' };
    }
    return { ok: true, value: `${amount}${draft.customUnit}` };
  }
  const cleanedCron = draft.cronExpression.trim().replace(/\s+/g, ' ');
  if (!isValidCronExpression(cleanedCron)) {
    return {
      ok: false,
      error: 'Enter a valid 5-field UTC cron expression (e.g. "0 2 * * *" or "*/10 * * * *").',
    };
  }
  return { ok: true, value: cleanedCron };
}

export function formatScheduleBadge(interval: string | null | undefined): string {
  const cleaned = (interval ?? '').trim();
  if (!cleaned) return 'Scheduled';
  const lower = cleaned.toLowerCase();
  const preset = SCHEDULE_PRESET_OPTIONS.find((opt) => opt.value === lower);
  if (preset) return preset.badgeLabel;
  const match = SIMPLE_INTERVAL_RE.exec(lower);
  const amountStr = match?.[1];
  const unit = match?.[2];
  if (amountStr && unit) {
    const amount = Number.parseInt(amountStr, 10);
    if (unit === 'h' && amount === 1) return 'Hourly';
    if (unit === 'd' && amount === 1) return 'Daily';
    return `Every ${amount}${unit}`;
  }
  return `Cron: ${cleaned}`;
}

export function computeNextSyncLabel(
  entity: ConnectionEntityConfig,
  nowMs: number = Date.now(),
): string | null {
  if (!entity.isEnabled || entity.syncMode !== SyncMode.SCHEDULED || !entity.scheduleInterval) {
    return null;
  }
  const cleaned = entity.scheduleInterval.trim();
  const match = SIMPLE_INTERVAL_RE.exec(cleaned.toLowerCase());
  const amountStr = match?.[1];
  const unit = match?.[2];
  if (!amountStr || !unit) {
    return 'Cron (UTC)';
  }
  const amount = Number.parseInt(amountStr, 10);
  const unitMs =
    unit === 'm' ? 60_000 : unit === 'h' ? 60 * 60_000 : 24 * 60 * 60_000;
  const stepMs = amount * unitMs;
  const anchorMs = entity.lastSyncedAtUtc ? Date.parse(entity.lastSyncedAtUtc) : nowMs;
  if (Number.isNaN(anchorMs)) return null;
  let nextMs = anchorMs + stepMs;
  if (nextMs <= nowMs) {
    const stepsAhead = Math.floor((nowMs - anchorMs) / stepMs) + 1;
    nextMs = anchorMs + stepsAhead * stepMs;
  }
  const nowDate = new Date(nowMs);
  const nextDate = new Date(nextMs);
  const isSameLocalDay =
    nowDate.getFullYear() === nextDate.getFullYear() &&
    nowDate.getMonth() === nextDate.getMonth() &&
    nowDate.getDate() === nextDate.getDate();
  const formatted = isSameLocalDay
    ? formatLocalTime(nextDate.toISOString())
    : formatLocalTimestamp(nextDate.toISOString());
  return `Next ${formatted}`;
}

export interface SyncSchedulePickerProps {
  readonly idPrefix: string;
  readonly draft: ScheduleDraft;
  readonly onChange: (next: ScheduleDraft) => void;
  readonly disabled?: boolean;
  readonly error?: string | null;
}

export function SyncSchedulePicker({
  idPrefix,
  draft,
  onChange,
  disabled = false,
  error,
}: SyncSchedulePickerProps): React.JSX.Element {
  return (
    <div className="min-w-0 space-y-3">
      <div className="space-y-1.5">
        <Label className="text-xs">Schedule Type</Label>
        <div>
          <SegmentedControl<ScheduleInputMode>
            ariaLabel="Schedule type"
            value={draft.mode}
            disabled={disabled}
            onChange={(mode) => onChange({ ...draft, mode })}
            options={[
              { value: 'preset', label: 'Presets' },
              { value: 'custom_interval', label: 'Custom Interval' },
              { value: 'cron', label: 'Cron (UTC)' },
            ]}
          />
        </div>
      </div>

      {draft.mode === 'preset' ? (
        <div className="space-y-1.5">
          <Label htmlFor={`${idPrefix}-preset`} className="text-xs">
            Sync Interval
          </Label>
          <Select
            value={draft.preset}
            disabled={disabled}
            onValueChange={(preset) => onChange({ ...draft, preset })}
          >
            <SelectTrigger
              id={`${idPrefix}-preset`}
              aria-label="Sync interval"
              className="h-8 w-full max-w-[240px] text-xs"
            >
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {SCHEDULE_PRESET_OPTIONS.map((opt) => (
                <SelectItem key={opt.value} value={opt.value}>
                  {opt.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
      ) : null}

      {draft.mode === 'custom_interval' ? (
        <div className="space-y-1.5">
          <Label htmlFor={`${idPrefix}-custom-amount`} className="text-xs">
            Run Every (minimum 1 minute)
          </Label>
          <div className="flex items-center gap-2">
            <Input
              id={`${idPrefix}-custom-amount`}
              aria-label="Custom interval amount"
              type="number"
              min={1}
              max={9999}
              step={1}
              disabled={disabled}
              value={draft.customAmount}
              onChange={(e) => onChange({ ...draft, customAmount: e.target.value })}
              className="h-8 w-24 font-mono text-xs tabular-nums"
              placeholder="30"
            />
            <Select
              value={draft.customUnit}
              disabled={disabled}
              onValueChange={(unit) => {
                const valid = CUSTOM_UNIT_OPTIONS.find((u) => u.value === unit);
                if (valid) onChange({ ...draft, customUnit: valid.value });
              }}
            >
              <SelectTrigger
                id={`${idPrefix}-custom-unit`}
                aria-label="Custom interval unit"
                className="h-8 w-32 text-xs"
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {CUSTOM_UNIT_OPTIONS.map((opt) => (
                  <SelectItem key={opt.value} value={opt.value}>
                    {opt.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
          <p className="text-xs text-muted-foreground">
            Examples: every 10 minutes (<code className="font-mono">10m</code>), every 2 hours (
            <code className="font-mono">2h</code>), or every 7 days (
            <code className="font-mono">7d</code>).
          </p>
        </div>
      ) : null}

      {draft.mode === 'cron' ? (
        <div className="space-y-1.5">
          <Label htmlFor={`${idPrefix}-cron`} className="text-xs">
            5-Field Cron Expression (UTC)
          </Label>
          <Input
            id={`${idPrefix}-cron`}
            aria-label="Cron expression (UTC)"
            disabled={disabled}
            value={draft.cronExpression}
            onChange={(e) => onChange({ ...draft, cronExpression: e.target.value })}
            placeholder="0 2 * * *"
            className="h-8 max-w-[260px] font-mono text-xs"
          />
          <p className="text-xs text-muted-foreground">
            Format: <code className="font-mono">min hour day month weekday</code> — e.g.{' '}
            <code className="font-mono">0 2 * * *</code> (daily at 02:00 UTC) or{' '}
            <code className="font-mono">0 6 * * 1-5</code> (weekdays at 06:00 UTC).
          </p>
        </div>
      ) : null}

      {error ? <p className="text-xs font-medium text-destructive">{error}</p> : null}
    </div>
  );
}
