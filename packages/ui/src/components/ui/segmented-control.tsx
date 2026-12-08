import type React from 'react';

export interface SegmentedControlOption<T extends string> {
  readonly value: T;
  readonly label: string;
  readonly icon?: React.ReactNode;
  readonly badge?: React.ReactNode;
}

export interface SegmentedControlProps<T extends string> {
  readonly value: T;
  readonly onChange: (value: T) => void;
  readonly options: readonly SegmentedControlOption<T>[];
  readonly ariaLabel: string;
  readonly role?: 'group' | 'tablist';
  readonly disabled?: boolean;
}

export function SegmentedControl<T extends string>({
  value,
  onChange,
  options,
  ariaLabel,
  role = 'group',
  disabled = false,
}: SegmentedControlProps<T>) {
  const isTablist = role === 'tablist';

  return (
    <div
      className="inline-flex rounded-md border border-border bg-muted/40 p-0.5 text-xs"
      role={role}
      aria-label={ariaLabel}
    >
      {options.map((option) => {
        const isSelected = option.value === value;
        return (
          <button
            key={option.value}
            type="button"
            disabled={disabled}
            role={isTablist ? 'tab' : undefined}
            aria-selected={isTablist ? isSelected : undefined}
            aria-pressed={!isTablist ? isSelected : undefined}
            onClick={() => onChange(option.value)}
            className={`inline-flex items-center gap-1.5 rounded-xs px-2.5 py-1 font-medium transition-colors focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring disabled:pointer-events-none disabled:opacity-50 ${
              isSelected
                ? 'bg-background text-foreground shadow-2xs'
                : 'text-muted-foreground hover:text-foreground'
            }`}
          >
            {option.icon ?? null}
            <span>{option.label}</span>
            {option.badge ?? null}
          </button>
        );
      })}
    </div>
  );
}
