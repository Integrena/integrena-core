import { Button, Input } from '@integrena/ui';
import { Plus, Trash2 } from 'lucide-react';
import React from 'react';
import { PolicyFieldType, type PolicyFieldSpec } from '../../../domain';

const HHMM_RE = /^([01]\d|2[0-3]):[0-5]\d$/;

export interface TimeRangeItem {
  readonly start_local: string;
  readonly end_local: string;
  readonly label: string;
}

export function readTimeRanges(val: unknown): readonly TimeRangeItem[] {
  if (!Array.isArray(val)) return [];
  return val
    .filter((item): item is Record<string, unknown> => typeof item === 'object' && item !== null)
    .map((item) => ({
      start_local: typeof item.start_local === 'string' ? item.start_local : '12:00',
      end_local: typeof item.end_local === 'string' ? item.end_local : '13:00',
      label: typeof item.label === 'string' ? item.label : '',
    }));
}

export function validatePolicyConfigFields(
  fields: readonly PolicyFieldSpec[],
  config: Readonly<Record<string, unknown>>,
): string | null {
  for (const field of fields) {
    const hasKey = Object.prototype.hasOwnProperty.call(config, field.key);
    const val = hasKey ? config[field.key] : field.defaultValue;

    if (field.fieldType === PolicyFieldType.TIME_HHMM) {
      if (val === null || val === undefined || val === '') {
        if (field.required) return `${field.label} is required (HH:MM).`;
      } else if (typeof val !== 'string' || !HHMM_RE.test(val.trim())) {
        return `${field.label} must use 24-hour HH:MM format (e.g. 09:00).`;
      }
    } else if (field.fieldType === PolicyFieldType.INTEGER) {
      if (val === null || val === undefined || val === '') {
        if (field.required) return `${field.label} is required.`;
      } else if (typeof val !== 'number' || !Number.isInteger(val)) {
        return `${field.label} must be a whole number.`;
      } else {
        if (field.minValue !== null && val < field.minValue) {
          return `${field.label} must be at least ${field.minValue}.`;
        }
        if (field.maxValue !== null && val > field.maxValue) {
          return `${field.label} must be at most ${field.maxValue}.`;
        }
      }
    } else if (field.fieldType === PolicyFieldType.TIME_RANGES) {
      const items = readTimeRanges(val);
      for (let i = 0; i < items.length; i += 1) {
        const item = items[i];
        if (!item) continue;
        if (!HHMM_RE.test(item.start_local.trim()) || !HHMM_RE.test(item.end_local.trim())) {
          return `${field.label} interval ${i + 1} must use HH:MM times.`;
        }
        if (item.end_local.trim() <= item.start_local.trim()) {
          return `${field.label} interval ${i + 1} end time must be after start time.`;
        }
        if (!item.label.trim()) {
          return `${field.label} interval ${i + 1} requires a description label.`;
        }
      }
    } else if (field.fieldType === PolicyFieldType.STRING && field.required) {
      if (typeof val !== 'string' || !val.trim()) {
        return `${field.label} is required.`;
      }
    } else if (field.fieldType === PolicyFieldType.SELECT) {
      if (val === null || val === undefined || val === '') {
        if (field.required) return `${field.label} is required.`;
      } else if (
        typeof val !== 'string' ||
        (field.options.length > 0 && !field.options.some((opt) => opt.value === val))
      ) {
        return `${field.label} must be a supported option.`;
      }
    } else if (field.fieldType === PolicyFieldType.WEEKDAYS && field.required) {
      const validDays =
        Array.isArray(val) &&
        val.length > 0 &&
        val.every((d) => typeof d === 'number' && Number.isInteger(d) && d >= 0 && d <= 6);
      if (!validDays) {
        return `${field.label} requires at least one weekday.`;
      }
    }
  }
  return null;
}

export interface PolicyTimeRangesFieldProps {
  readonly field: PolicyFieldSpec;
  readonly value: unknown;
  readonly disabled: boolean;
  readonly onChange: (next: readonly TimeRangeItem[]) => void;
}

export function PolicyTimeRangesField({
  field,
  value,
  disabled,
  onChange,
}: PolicyTimeRangesFieldProps): React.JSX.Element {
  const items = readTimeRanges(value);

  return (
    <div className="space-y-2.5">
      <div className="flex items-center justify-between">
        <div>
          <p className="text-sm font-medium text-foreground">{field.label}</p>
          {field.description ? (
            <p className="text-xs text-muted-foreground">{field.description}</p>
          ) : null}
        </div>
        {!disabled ? (
          <Button
            type="button"
            size="sm"
            variant="outline"
            className="gap-1.5"
            onClick={() =>
              onChange([
                ...items,
                { start_local: '12:00', end_local: '13:00', label: 'Peak Blackout' },
              ])
            }
          >
            <Plus aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Add Interval</span>
          </Button>
        ) : null}
      </div>
      {items.length === 0 ? (
        <p className="text-xs text-muted-foreground">No intervals configured.</p>
      ) : (
        <div className="space-y-2">
          {items.map((item, idx) => (
            <div
              key={`${field.key}-${idx}`}
              className="grid grid-cols-1 gap-2 rounded-md border border-border p-3 sm:grid-cols-[110px_110px_1fr_auto]"
            >
              <Input
                aria-label={`${field.label} ${idx + 1} start`}
                value={item.start_local}
                disabled={disabled}
                placeholder="12:00"
                onChange={(e) =>
                  onChange(
                    items.map((r, i) => (i === idx ? { ...r, start_local: e.target.value } : r)),
                  )
                }
              />
              <Input
                aria-label={`${field.label} ${idx + 1} end`}
                value={item.end_local}
                disabled={disabled}
                placeholder="13:30"
                onChange={(e) =>
                  onChange(
                    items.map((r, i) => (i === idx ? { ...r, end_local: e.target.value } : r)),
                  )
                }
              />
              <Input
                aria-label={`${field.label} ${idx + 1} label`}
                value={item.label}
                disabled={disabled}
                placeholder="Interval description"
                onChange={(e) =>
                  onChange(items.map((r, i) => (i === idx ? { ...r, label: e.target.value } : r)))
                }
              />
              {!disabled ? (
                <Button
                  type="button"
                  size="icon"
                  variant="ghost"
                  aria-label={`Remove ${item.label || `interval ${idx + 1}`}`}
                  onClick={() => onChange(items.filter((_, i) => i !== idx))}
                >
                  <Trash2 aria-hidden="true" className="h-4 w-4 text-muted-foreground" />
                </Button>
              ) : null}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
