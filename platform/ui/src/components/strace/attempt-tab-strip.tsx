import {
  ArrowRight,
  CheckCircle2,
  CircleDot,
  Clock,
  FlaskConical,
  RotateCcw,
  XCircle,
} from 'lucide-react';
import React, { Fragment } from 'react';
import { cn } from '../../lib/utils';
import { StatusTone, type StatusToneValue } from './status-badge';

export interface AttemptTabItem {
  readonly id: string;
  readonly label: string;
  readonly subtitle?: string;
  readonly tone?: StatusToneValue;
}

export interface AttemptTabStripProps {
  readonly attempts: readonly AttemptTabItem[];
  readonly activeAttemptId: string;
  readonly onSelectAttempt: (attemptId: string) => void;
  readonly ariaLabel?: string;
  readonly minAttempts?: number;
  readonly className?: string;
}

const ACTIVE_TAB_TONE_CLASSES: Readonly<Record<StatusToneValue, string>> = {
  healthy: 'border-[var(--status-healthy-fg)] text-[var(--status-healthy-fg)] font-semibold',
  warning: 'border-[var(--status-warning-fg)] text-[var(--status-warning-fg)] font-semibold',
  critical: 'border-destructive text-destructive font-semibold',
  shadow: 'border-primary text-primary font-semibold',
  replay: 'border-primary text-primary font-semibold',
  neutral: 'border-foreground text-foreground font-semibold',
};

const INACTIVE_TAB_TONE_CLASSES: Readonly<Record<StatusToneValue, string>> = {
  healthy:
    'border-transparent text-[var(--status-healthy-fg)]/80 hover:text-[var(--status-healthy-fg)]',
  warning:
    'border-transparent text-[var(--status-warning-fg)]/80 hover:text-[var(--status-warning-fg)]',
  critical: 'border-transparent text-destructive/80 hover:text-destructive',
  shadow: 'border-transparent text-muted-foreground hover:text-foreground',
  replay: 'border-transparent text-muted-foreground hover:text-foreground',
  neutral: 'border-transparent text-muted-foreground hover:text-foreground',
};

function renderAttemptToneIcon(tone: StatusToneValue): React.ReactNode {
  switch (tone) {
    case StatusTone.HEALTHY:
      return <CheckCircle2 aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />;
    case StatusTone.CRITICAL:
      return <XCircle aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />;
    case StatusTone.WARNING:
      return <Clock aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />;
    case StatusTone.SHADOW:
      return <FlaskConical aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />;
    case StatusTone.REPLAY:
      return <RotateCcw aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />;
    case StatusTone.NEUTRAL:
      return <CircleDot aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />;
  }
}

/**
 * Horizontal arrow-separated execution attempt switcher for business trace timelines.
 */
export function AttemptTabStrip({
  attempts,
  activeAttemptId,
  onSelectAttempt,
  ariaLabel = 'Execution attempts',
  minAttempts = 2,
  className,
}: AttemptTabStripProps) {
  if (attempts.length < minAttempts) {
    return null;
  }

  return (
    <div
      role="tablist"
      aria-label={ariaLabel}
      className={cn(
        'flex flex-wrap items-center gap-x-3 gap-y-2 border-b border-border',
        className,
      )}
    >
      {attempts.map((attempt, index) => {
        const tone = attempt.tone ?? StatusTone.NEUTRAL;
        const isSelected = attempt.id === activeAttemptId;

        return (
          <Fragment key={attempt.id}>
            {index > 0 ? (
              <ArrowRight
                aria-hidden="true"
                className="mb-1.5 h-3.5 w-3.5 shrink-0 text-muted-foreground/50"
              />
            ) : null}
            <button
              type="button"
              role="tab"
              aria-selected={isSelected}
              onClick={() => onSelectAttempt(attempt.id)}
              className={cn(
                '-mb-px inline-flex items-center gap-1.5 border-b-2 px-1 pb-2.5 pt-1 text-xs transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                isSelected ? ACTIVE_TAB_TONE_CLASSES[tone] : INACTIVE_TAB_TONE_CLASSES[tone],
              )}
            >
              {renderAttemptToneIcon(tone)}
              <span>{attempt.label}</span>
              {attempt.subtitle ? (
                <span className="font-normal opacity-75">· {attempt.subtitle}</span>
              ) : null}
            </button>
          </Fragment>
        );
      })}
    </div>
  );
}
