import { Checkbox, StatusBadge, StatusTone } from '@integrena/ui';
import React from 'react';
import type { DiscoveredEntity } from '../../../domain';

export interface DiscoveredEntityCardProps {
  readonly item: DiscoveredEntity;
  readonly isSelected: boolean;
  readonly isSaving: boolean;
  readonly onToggle: (entityName: string) => void;
}

export function DiscoveredEntityCard({
  item,
  isSelected,
  isSaving,
  onToggle,
}: DiscoveredEntityCardProps): React.JSX.Element {
  const isSubscribed = item.alreadySelected;
  const isUnmapped = item.canonicalEntityType === null;
  const isDisabled = isSubscribed || isUnmapped || isSaving;
  const isChecked = !isUnmapped && (isSubscribed || isSelected);

  return (
    <label
      className={`flex min-w-0 items-start gap-3 rounded-lg border p-3.5 transition-colors ${
        isSubscribed || isUnmapped
          ? 'cursor-default border-border/60 bg-muted/20 opacity-75'
          : isChecked
            ? 'cursor-pointer border-primary/60 bg-primary/5'
            : 'cursor-pointer border-border bg-card hover:bg-muted/30'
      }`}
    >
      <Checkbox
        checked={isChecked}
        disabled={isDisabled}
        onCheckedChange={() => {
          if (!isSubscribed && !isUnmapped) onToggle(item.name);
        }}
        className="mt-0.5"
      />
      <div className="min-w-0 flex-1 space-y-1">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <span className="font-mono text-sm font-semibold text-foreground">{item.name}</span>
          <div className="flex items-center gap-1.5">
            {item.canonicalEntityType ? (
              <StatusBadge tone={StatusTone.REPLAY} label={item.canonicalEntityType} />
            ) : (
              <StatusBadge tone={StatusTone.NEUTRAL} label="Not yet supported" />
            )}
            {isSubscribed ? <StatusBadge tone={StatusTone.HEALTHY} label="Subscribed" /> : null}
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-x-3 gap-y-0.5 text-xs text-muted-foreground">
          {item.primaryKey ? <span className="font-mono">PK: {item.primaryKey}</span> : null}
          <span>{item.fields.length} fields</span>
        </div>
      </div>
    </label>
  );
}
