import {
  CopyableIdPill,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import { AlertTriangle } from 'lucide-react';
import React from 'react';
import { EntityColumnDataType } from '../../domain';
import { mapOpsStatusTone } from './status-mapping';

export interface ReadOnlyFieldItem {
  readonly key: string;
  readonly label: string;
  readonly value: React.ReactNode;
  readonly badge?: React.ReactNode;
  readonly title?: string;
  readonly errors?: readonly string[];
}

export function ReadOnlyFieldGrid({
  items,
}: {
  readonly items: readonly ReadOnlyFieldItem[];
}): React.JSX.Element {
  return (
    <div className="grid grid-cols-1 gap-x-5 gap-y-4 sm:grid-cols-2 lg:grid-cols-3">
      {items.map((item) => {
        const hasError = (item.errors?.length ?? 0) > 0;
        return (
          <div key={item.key} className="min-w-0 space-y-1.5">
            <div className="flex min-w-0 items-center gap-1.5">
              <span
                className={`truncate text-xs font-medium ${
                  hasError ? 'text-destructive' : 'text-muted-foreground'
                }`}
                title={item.title}
              >
                {item.label}
              </span>
              {item.badge}
            </div>
            <div
              className={`flex min-h-9 min-w-0 items-center rounded-md border px-3 py-1.5 text-sm text-foreground ${
                hasError
                  ? 'border-destructive/40 bg-destructive/5'
                  : 'border-border/80 bg-muted/40'
              }`}
            >
              <div className="w-full min-w-0">{item.value}</div>
            </div>
            {hasError && item.errors ? (
              <div className="space-y-1 pt-0.5">
                {item.errors.map((errMsg, idx) => (
                  <div
                    key={`${item.key}-err-${idx}`}
                    className="flex items-start gap-1.5 text-xs font-medium text-destructive"
                  >
                    <AlertTriangle aria-hidden="true" className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                    <span>{errMsg}</span>
                  </div>
                ))}
              </div>
            ) : null}
          </div>
        );
      })}
    </div>
  );
}

const INTEGRENA_PREFIX_ID_REGEX =
  /^ig_(?:bat|job|slc|dlv|mev|mtr|sro|wko|trc|rpl|aud|con)_[a-zA-Z0-9_-]{4,}$/;

const RECOGNIZED_STATUS_SET = new Set([
  'ACTIVE',
  'DELIVERED',
  'NORMALIZED',
  'PROCESSING',
  'RECEIVED',
  'COMPLETED',
  'RUNNING',
  'PENDING',
  'PARTIAL_SLA',
  'FAILED',
  'DISPATCHED',
  'IN_FLIGHT',
  'INITIATED',
  'RETRYING',
  'OPEN',
  'ESCALATING',
  'ESCALATED',
  'RESOLVED',
  'HEALTHY',
  'WARNING',
  'CRITICAL',
  'EXPIRED',
  'CLOSED',
  'HALF_OPEN',
]);

export function formatRecordValueNode(val: unknown, dataType?: string): React.JSX.Element {
  if (val === null || val === undefined || val === '') {
    return <span className="text-sm text-muted-foreground/60">—</span>;
  }
  if (typeof val === 'boolean') {
    return (
      <StatusBadge
        label={val ? 'TRUE' : 'FALSE'}
        tone={val ? StatusTone.HEALTHY : StatusTone.NEUTRAL}
      />
    );
  }
  if (typeof val === 'number') {
    return (
      <span className="font-mono text-sm font-medium tabular-nums text-foreground">
        {val.toLocaleString('en-US', { maximumFractionDigits: 4 })}
      </span>
    );
  }
  if (typeof val === 'string') {
    const trimmed = val.trim();
    if (dataType === EntityColumnDataType.BADGE && trimmed.length > 0) {
      return <StatusBadge label={trimmed} tone={mapOpsStatusTone(trimmed)} />;
    }
    if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}/.test(trimmed)) {
      return (
        <span
          className="font-mono text-sm tabular-nums text-foreground"
          title={formatUtcTimestamp(trimmed)}
        >
          {formatLocalTimestamp(trimmed)}
        </span>
      );
    }
    const upper = trimmed.toUpperCase();
    if (trimmed.length <= 24 && RECOGNIZED_STATUS_SET.has(upper)) {
      return <StatusBadge label={upper} tone={mapOpsStatusTone(upper)} />;
    }
    if (
      (trimmed.length >= 36 && /^[a-f0-9-]+$/i.test(trimmed)) ||
      INTEGRENA_PREFIX_ID_REGEX.test(trimmed)
    ) {
      return <CopyableIdPill value={trimmed} truncateLength={22} />;
    }
    return <span className="break-words text-sm font-medium text-foreground">{val}</span>;
  }
  return <span className="break-all font-mono text-xs text-foreground">{JSON.stringify(val)}</span>;
}
