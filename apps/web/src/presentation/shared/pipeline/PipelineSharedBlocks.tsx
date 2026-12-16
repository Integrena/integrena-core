import { cn } from '@integrena/ui';
import { Check, Clock, X } from 'lucide-react';
import React, { useRef } from 'react';
import { CodeBlockViewer } from '../CodeBlockViewer';

export type PipelineStepState = 'completed' | 'failed' | 'pending' | 'skipped';

export interface PipelineStepperStep<TId extends string = string> {
  readonly id: TId;
  readonly label: string;
  readonly subtitle: string;
  readonly state: PipelineStepState;
  readonly tooltip?: string;
}

function resolveStepConnectorClass(
  fromState: PipelineStepState,
  toState: PipelineStepState,
): string {
  if (fromState === 'completed' && toState === 'completed') {
    return 'bg-emerald-600 dark:bg-emerald-500';
  }
  if (fromState === 'completed' && toState === 'failed') {
    return 'bg-destructive';
  }
  if (fromState === 'completed' && toState === 'pending') {
    return 'bg-emerald-600/50';
  }
  return 'bg-border';
}

function StepNodeCircle({
  state,
  stepNumber,
  isSelected,
}: {
  readonly state: PipelineStepState;
  readonly stepNumber: number;
  readonly isSelected: boolean;
}): React.JSX.Element {
  const activeRingClass = isSelected
    ? 'ring-2 ring-foreground/25 ring-offset-2 ring-offset-background'
    : '';

  switch (state) {
    case 'completed':
      return (
        <span
          className={cn(
            'flex h-7 w-7 items-center justify-center rounded-full bg-emerald-700 text-white shadow-xs transition-transform group-hover:scale-105',
            activeRingClass,
          )}
        >
          <Check aria-hidden="true" className="h-3.5 w-3.5 stroke-[2.5]" />
        </span>
      );
    case 'failed':
      return (
        <span
          className={cn(
            'flex h-7 w-7 items-center justify-center rounded-full bg-destructive text-destructive-foreground shadow-xs transition-transform group-hover:scale-105',
            activeRingClass,
          )}
        >
          <X aria-hidden="true" className="h-3.5 w-3.5 stroke-[2.5]" />
        </span>
      );
    case 'pending':
      return (
        <span
          className={cn(
            'flex h-7 w-7 items-center justify-center rounded-full border-2 border-status-warning-fg bg-background text-status-warning-fg transition-transform group-hover:scale-105',
            activeRingClass,
          )}
        >
          <Clock aria-hidden="true" className="h-3.5 w-3.5" />
        </span>
      );
    case 'skipped':
      return (
        <span
          className={cn(
            'flex h-7 w-7 items-center justify-center rounded-full border border-border bg-background text-[11px] font-medium text-muted-foreground transition-transform group-hover:scale-105',
            activeRingClass,
          )}
        >
          {stepNumber}
        </span>
      );
  }
}

export function PipelineProgressStepper<TId extends string>({
  steps,
  activeStepId,
  onSelectStep,
  ariaLabel = 'Pipeline stages',
  idPrefix,
}: {
  readonly steps: readonly PipelineStepperStep<TId>[];
  readonly activeStepId: TId;
  readonly onSelectStep: (stepId: TId) => void;
  readonly ariaLabel?: string;
  readonly idPrefix?: string;
}): React.JSX.Element {
  const tabRefs = useRef<(HTMLButtonElement | null)[]>([]);

  const handleKeyDown = (event: React.KeyboardEvent<HTMLButtonElement>, index: number): void => {
    if (steps.length === 0) return;
    let nextIndex: number | null = null;
    if (event.key === 'ArrowRight') {
      nextIndex = (index + 1) % steps.length;
    } else if (event.key === 'ArrowLeft') {
      nextIndex = (index - 1 + steps.length) % steps.length;
    } else if (event.key === 'Home') {
      nextIndex = 0;
    } else if (event.key === 'End') {
      nextIndex = steps.length - 1;
    }
    if (nextIndex === null) return;
    event.preventDefault();
    const target = steps[nextIndex];
    if (target) {
      onSelectStep(target.id);
      tabRefs.current[nextIndex]?.focus();
    }
  };

  return (
    <ol
      role="tablist"
      aria-label={ariaLabel}
      className="flex flex-col gap-y-4 pt-1 sm:flex-row sm:items-start sm:gap-y-0"
    >
      {steps.map((step, index) => {
        const prevStep = index > 0 ? steps[index - 1] : undefined;
        const nextStep = index < steps.length - 1 ? steps[index + 1] : undefined;
        const isSelected = activeStepId === step.id;
        const stepNumber = index + 1;
        const accessibleLabel = `${stepNumber}. ${step.label} (${step.state}) — ${step.subtitle}`;
        const labelClass =
          step.state === 'failed'
            ? 'font-semibold text-destructive'
            : isSelected
              ? 'font-semibold text-foreground'
              : step.state === 'completed'
                ? 'font-medium text-foreground'
                : step.state === 'pending'
                  ? 'font-medium text-status-warning-fg'
                  : 'text-muted-foreground';

        return (
          <li
            key={step.id}
            role="presentation"
            className="relative flex min-w-0 flex-1 flex-col items-center"
          >
            {prevStep ? (
              <div
                aria-hidden="true"
                className={cn(
                  'absolute top-3.5 right-1/2 left-0 hidden h-0.5 sm:block',
                  resolveStepConnectorClass(prevStep.state, step.state),
                )}
              />
            ) : null}
            {nextStep ? (
              <div
                aria-hidden="true"
                className={cn(
                  'absolute top-3.5 right-0 left-1/2 hidden h-0.5 sm:block',
                  resolveStepConnectorClass(step.state, nextStep.state),
                )}
              />
            ) : null}

            <button
              ref={(el) => {
                tabRefs.current[index] = el;
              }}
              id={idPrefix ? `${idPrefix}-tab-${step.id}` : undefined}
              type="button"
              role="tab"
              tabIndex={isSelected ? 0 : -1}
              title={step.tooltip ?? `${step.label} · ${step.subtitle}`}
              aria-label={accessibleLabel}
              aria-selected={isSelected}
              aria-controls={idPrefix ? `${idPrefix}-panel` : undefined}
              onClick={() => onSelectStep(step.id)}
              onKeyDown={(event) => handleKeyDown(event, index)}
              className="group relative z-10 flex max-w-full cursor-pointer flex-col items-center gap-1.5 rounded-md px-2 pt-0 pb-1 text-center focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              <StepNodeCircle
                state={step.state}
                stepNumber={stepNumber}
                isSelected={isSelected}
              />
              <span
                className={cn(
                  'max-w-full truncate text-xs transition-colors group-hover:text-foreground',
                  labelClass,
                )}
              >
                {step.label}
              </span>
              <span className="max-w-full truncate font-mono text-[11px] text-muted-foreground">
                {step.subtitle}
              </span>
            </button>
          </li>
        );
      })}
    </ol>
  );
}

export function formatDurationCompact(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || Number.isNaN(ms)) {
    return '—';
  }
  if (ms < 1_000) {
    return `${Math.round(ms)} ms`;
  }
  if (ms < 60_000) {
    return `${(ms / 1_000).toFixed(2)} s`;
  }
  const mins = Math.floor(ms / 60_000);
  const secs = Math.round((ms % 60_000) / 1_000);
  return `${mins}m ${secs}s`;
}

export interface PayloadBodyBlockProps {
  readonly title: string;
  readonly payload: Readonly<Record<string, unknown>> | null | undefined;
  readonly badge?: React.ReactNode;
  readonly headerExtra?: React.ReactNode;
  readonly emptyText?: string;
  readonly maxHeightClass?: string;
}

export function PayloadBodyBlock({
  title,
  payload,
  badge,
  headerExtra,
  emptyText = 'No payload captured for this stage.',
  maxHeightClass = 'max-h-[380px]',
}: PayloadBodyBlockProps): React.JSX.Element {
  const formattedJson = payload ? JSON.stringify(payload, null, 2) : null;

  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <h4 className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
            {title}
          </h4>
          {badge}
        </div>
        {headerExtra}
      </div>

      {formattedJson ? (
        <CodeBlockViewer
          value={formattedJson}
          language="json"
          label={title}
          maxHeightClass={maxHeightClass}
        />
      ) : (
        <div className="rounded-lg border border-dashed border-border bg-muted/20 px-4 py-6 text-center text-xs text-muted-foreground">
          {emptyText}
        </div>
      )}
    </div>
  );
}
