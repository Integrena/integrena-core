import { Button, Input } from '@integrena/ui';
import { Plus, Trash2 } from 'lucide-react';
import React from 'react';

export interface ScopeEntry {
  readonly key: string;
  readonly value: string;
}

export function scopeJsonToEntries(scope: Readonly<Record<string, unknown>>): ScopeEntry[] {
  return Object.entries(scope).map(([key, val]) => ({
    key,
    value: val === null || val === undefined ? '' : String(val),
  }));
}

export function entriesToScopeJson(entries: readonly ScopeEntry[]): Record<string, string> {
  const result: Record<string, string> = {};
  for (const entry of entries) {
    const cleanKey = entry.key.trim();
    const cleanVal = entry.value.trim();
    if (cleanKey && cleanVal) {
      result[cleanKey] = cleanVal;
    }
  }
  return result;
}

export interface PolicyScopeEditorProps {
  readonly entries: readonly ScopeEntry[];
  readonly disabled: boolean;
  readonly onChange: (next: readonly ScopeEntry[]) => void;
}

export function PolicyScopeEditor({
  entries,
  disabled,
  onChange,
}: PolicyScopeEditorProps): React.JSX.Element {
  return (
    <div className="space-y-2">
      <div className="flex items-center justify-between">
        <div>
          <p className="text-xs font-medium text-foreground">Scope Targeting (Optional)</p>
          <p className="text-xs text-muted-foreground">
            Leave empty for global scope, or target key/value tags (e.g. tariff_class = RESIDENTIAL).
          </p>
        </div>
        {!disabled ? (
          <Button
            type="button"
            size="sm"
            variant="outline"
            className="gap-1.5"
            onClick={() => onChange([...entries, { key: '', value: '' }])}
          >
            <Plus aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Add Scope Tag</span>
          </Button>
        ) : null}
      </div>
      {entries.length === 0 ? (
        <p className="text-xs text-muted-foreground">Global — applies across all scopes.</p>
      ) : (
        <div className="space-y-2">
          {entries.map((entry, idx) => (
            <div
              key={`scope-${idx}`}
              className="grid grid-cols-1 gap-2 sm:grid-cols-[1fr_1fr_auto]"
            >
              <Input
                aria-label={`Scope key ${idx + 1}`}
                value={entry.key}
                disabled={disabled}
                placeholder="tariff_class"
                onChange={(e) =>
                  onChange(entries.map((r, i) => (i === idx ? { ...r, key: e.target.value } : r)))
                }
              />
              <Input
                aria-label={`Scope value ${idx + 1}`}
                value={entry.value}
                disabled={disabled}
                placeholder="RESIDENTIAL"
                onChange={(e) =>
                  onChange(
                    entries.map((r, i) => (i === idx ? { ...r, value: e.target.value } : r)),
                  )
                }
              />
              {!disabled ? (
                <Button
                  type="button"
                  size="icon"
                  variant="ghost"
                  aria-label={`Remove scope tag ${idx + 1}`}
                  onClick={() => onChange(entries.filter((_, i) => i !== idx))}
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
