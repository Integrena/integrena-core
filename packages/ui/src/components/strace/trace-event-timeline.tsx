import { cn } from '../../lib/utils';
import { StatusTone, type StatusToneValue } from './status-badge';

export interface TraceEventMetadataChip {
  readonly key: string;
  readonly value: string;
}

export interface TraceEventTimelineItem {
  readonly id: string;
  readonly label: string;
  readonly actor: string;
  readonly timestamp: string;
  readonly timestampTitle?: string;
  readonly tone?: StatusToneValue;
  readonly badgeText?: string;
  readonly metadataChips?: readonly TraceEventMetadataChip[];
  readonly rawMetadataJson?: string;
}

export interface TraceEventTimelineProps {
  readonly events: readonly TraceEventTimelineItem[];
  readonly emptyMessage?: string;
  readonly className?: string;
}

const DOT_TONE_CLASSES: Readonly<Record<StatusToneValue, string>> = {
  healthy: 'bg-status-healthy-fg',
  warning: 'bg-status-warning-fg',
  critical: 'bg-status-critical-fg',
  shadow: 'bg-status-shadow-fg',
  replay: 'bg-status-replay-fg',
  neutral: 'bg-muted-foreground/60',
};

/**
 * Chronological vertical timeline for immutable business TraceEvents across apps.
 */
export function TraceEventTimeline({
  events,
  emptyMessage = 'No audit events recorded yet.',
  className,
}: TraceEventTimelineProps) {
  if (events.length === 0) {
    return <p className="py-8 text-center text-xs text-muted-foreground">{emptyMessage}</p>;
  }

  return (
    <ol className={cn('relative space-y-4 border-l border-border pl-4', className)}>
      {events.map((event) => {
        const tone = event.tone ?? StatusTone.NEUTRAL;
        const chips = event.metadataChips ?? [];

        return (
          <li key={event.id} className="relative space-y-1 text-xs">
            <span
              aria-hidden="true"
              className={cn(
                'absolute -left-[21px] top-1.5 h-2.5 w-2.5 rounded-full ring-2 ring-background',
                DOT_TONE_CLASSES[tone],
              )}
            />
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex flex-wrap items-center gap-2">
                {event.badgeText ? (
                  <span className="rounded-md bg-accent px-2 py-0.5 font-mono font-semibold text-foreground">
                    {event.badgeText}
                  </span>
                ) : null}
                {event.label ? (
                  <span className="font-medium text-foreground">{event.label}</span>
                ) : null}
                <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground">
                  {event.actor}
                </span>
              </div>
              <span
                className="font-mono text-[11px] text-muted-foreground tabular-nums"
                title={event.timestampTitle ?? event.timestamp}
              >
                {event.timestamp}
              </span>
            </div>

            {chips.length > 0 ? (
              <div className="flex flex-wrap gap-1.5 pt-0.5">
                {chips.map((entry) => (
                  <span
                    key={entry.key}
                    title={`${entry.key}: ${entry.value}`}
                    className="inline-flex max-w-full items-center gap-1 rounded border border-border bg-muted/40 px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground"
                  >
                    <span className="font-semibold text-foreground/80">{entry.key}:</span>
                    <span className="max-w-[320px] truncate">{entry.value}</span>
                  </span>
                ))}
              </div>
            ) : null}

            {event.rawMetadataJson ? (
              <pre className="mt-2 overflow-x-auto rounded-lg border border-border bg-card p-2.5 font-mono text-xs text-foreground">
                {event.rawMetadataJson}
              </pre>
            ) : null}
          </li>
        );
      })}
    </ol>
  );
}
