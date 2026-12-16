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
import React, { useMemo } from 'react';
import { PolicyFieldType, type PolicyFieldSpec } from '../../../domain';
import { PolicyTimeRangesField } from './PolicyTimeRangesField';

const WEEKDAY_OPTIONS: readonly { readonly index: number; readonly label: string }[] = [
  { index: 0, label: 'Mon' },
  { index: 1, label: 'Tue' },
  { index: 2, label: 'Wed' },
  { index: 3, label: 'Thu' },
  { index: 4, label: 'Fri' },
  { index: 5, label: 'Sat' },
  { index: 6, label: 'Sun' },
];

function readWeekdays(val: unknown): readonly number[] {
  if (!Array.isArray(val)) return [0, 1, 2, 3, 4];
  return val.filter((d): d is number => typeof d === 'number');
}

function resolveFieldValue(
  config: Readonly<Record<string, unknown>>,
  field: PolicyFieldSpec,
): unknown {
  if (Object.prototype.hasOwnProperty.call(config, field.key)) {
    return config[field.key];
  }
  return field.defaultValue ?? '';
}

export interface DynamicPolicyConfigFieldsProps {
  readonly fields: readonly PolicyFieldSpec[];
  readonly config: Readonly<Record<string, unknown>>;
  readonly disabled: boolean;
  readonly onChange: (key: string, value: unknown) => void;
}

export function DynamicPolicyConfigFields({
  fields,
  config,
  disabled,
  onChange,
}: DynamicPolicyConfigFieldsProps): React.JSX.Element {
  const sections = useMemo(() => {
    const grouped = new Map<string, PolicyFieldSpec[]>();
    for (const field of fields) {
      const list = grouped.get(field.section) ?? [];
      list.push(field);
      grouped.set(field.section, list);
    }
    return Array.from(grouped.entries());
  }, [fields]);

  return (
    <div className="space-y-5">
      {sections.map(([sectionName, sectionFields]) => {
        const booleanFields = sectionFields.filter(
          (f) => f.fieldType === PolicyFieldType.BOOLEAN,
        );
        const rangeFields = sectionFields.filter(
          (f) => f.fieldType === PolicyFieldType.TIME_RANGES,
        );
        const scalarFields = sectionFields.filter(
          (f) =>
            f.fieldType !== PolicyFieldType.BOOLEAN &&
            f.fieldType !== PolicyFieldType.TIME_RANGES,
        );

        return (
          <FormSection key={sectionName} title={sectionName}>
            <div className="space-y-4">
              {scalarFields.length > 0 ? (
                <FormGrid>
                  {scalarFields.map((field) => {
                    const value = resolveFieldValue(config, field);
                    const inputId = `policy-cfg-${field.key}`;
                    if (field.fieldType === PolicyFieldType.WEEKDAYS) {
                      const days = readWeekdays(value);
                      return (
                        <FormRow key={field.key} label={field.label}>
                          <div
                            className="flex flex-wrap gap-1.5"
                            role="group"
                            aria-label={field.label}
                          >
                            {WEEKDAY_OPTIONS.map((day) => {
                              const active = days.includes(day.index);
                              return (
                                <Button
                                  key={day.index}
                                  type="button"
                                  size="xs"
                                  variant={active ? 'default' : 'outline'}
                                  aria-pressed={active}
                                  disabled={disabled}
                                  onClick={() => {
                                    const next = active
                                      ? days.filter((d) => d !== day.index)
                                      : [...days, day.index].sort((a, b) => a - b);
                                    if (next.length > 0) onChange(field.key, next);
                                  }}
                                >
                                  {day.label}
                                </Button>
                              );
                            })}
                          </div>
                        </FormRow>
                      );
                    }
                    if (field.fieldType === PolicyFieldType.SELECT) {
                      return (
                        <FormRow key={field.key} label={field.label} htmlFor={inputId}>
                          <Select
                            value={value === null || value === undefined ? '' : String(value)}
                            disabled={disabled}
                            onValueChange={(v) => onChange(field.key, v)}
                          >
                            <SelectTrigger id={inputId}>
                              <SelectValue placeholder={field.placeholder || 'Select...'} />
                            </SelectTrigger>
                            <SelectContent>
                              {field.options.map((opt) => (
                                <SelectItem key={opt.value} value={opt.value}>
                                  {opt.label}
                                </SelectItem>
                              ))}
                            </SelectContent>
                          </Select>
                        </FormRow>
                      );
                    }
                    if (field.fieldType === PolicyFieldType.INTEGER) {
                      return (
                        <FormRow key={field.key} label={field.label} htmlFor={inputId}>
                          <Input
                            id={inputId}
                            type="number"
                            step={1}
                            min={field.minValue ?? undefined}
                            max={field.maxValue ?? undefined}
                            value={value === null || value === undefined ? '' : String(value)}
                            disabled={disabled}
                            placeholder={field.placeholder}
                            onChange={(e) => {
                              const raw = e.target.value;
                              if (raw === '') {
                                onChange(field.key, null);
                                return;
                              }
                              const trimmed = raw.trim();
                              if (/^-?\d+$/.test(trimmed)) {
                                onChange(field.key, Number.parseInt(trimmed, 10));
                              } else {
                                onChange(field.key, raw);
                              }
                            }}
                          />
                        </FormRow>
                      );
                    }
                    return (
                      <FormRow key={field.key} label={field.label} htmlFor={inputId}>
                        <Input
                          id={inputId}
                          value={value === null || value === undefined ? '' : String(value)}
                          disabled={disabled}
                          placeholder={field.placeholder}
                          onChange={(e) =>
                            onChange(
                              field.key,
                              !field.required && !e.target.value.trim() ? null : e.target.value,
                            )
                          }
                        />
                      </FormRow>
                    );
                  })}
                </FormGrid>
              ) : null}

              {rangeFields.map((field) => (
                <PolicyTimeRangesField
                  key={field.key}
                  field={field}
                  value={resolveFieldValue(config, field)}
                  disabled={disabled}
                  onChange={(next) => onChange(field.key, next)}
                />
              ))}

              {booleanFields.length > 0 ? (
                <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
                  {booleanFields.map((field) => {
                    const checked = Boolean(resolveFieldValue(config, field));
                    const switchId = `policy-cfg-${field.key}`;
                    return (
                      <div
                        key={field.key}
                        className="flex items-center justify-between rounded-md border border-border px-3.5 py-2.5"
                      >
                        <div className="space-y-0.5 pr-3">
                          <Label htmlFor={switchId} className="text-sm font-medium text-foreground">
                            {field.label}
                          </Label>
                          {field.description ? (
                            <p className="text-xs text-muted-foreground">{field.description}</p>
                          ) : null}
                        </div>
                        <Switch
                          id={switchId}
                          checked={checked}
                          disabled={disabled}
                          onCheckedChange={(val) => onChange(field.key, val)}
                        />
                      </div>
                    );
                  })}
                </div>
              ) : null}
            </div>
          </FormSection>
        );
      })}
    </div>
  );
}
