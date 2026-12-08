import { Switch } from './switch';

export interface StatusSwitchCellProps {
  readonly checked: boolean;
  readonly disabled?: boolean;
  readonly label: string;
  readonly activeLabel?: string;
  readonly inactiveLabel?: string;
  readonly onToggle: (nextActive: boolean) => void;
}

export function StatusSwitchCell({
  checked,
  disabled = false,
  label,
  activeLabel = 'Active',
  inactiveLabel = 'Inactive',
  onToggle,
}: StatusSwitchCellProps) {
  return (
    <div className="inline-flex items-center gap-2">
      <Switch
        checked={checked}
        disabled={disabled}
        aria-label={label}
        onCheckedChange={onToggle}
        className="scale-90"
      />
      <span className={`text-xs ${checked ? 'text-foreground' : 'text-muted-foreground'}`}>
        {checked ? activeLabel : inactiveLabel}
      </span>
    </div>
  );
}
