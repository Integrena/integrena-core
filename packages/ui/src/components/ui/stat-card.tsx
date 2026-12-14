import * as React from 'react';
import { cn } from '../../lib/utils';
import { Card, CardContent } from './card';

export type StatCardTone = 'default' | 'healthy' | 'warning' | 'critical';

export interface StatCardProps {
  readonly title: React.ReactNode;
  readonly value: React.ReactNode;
  readonly subtitle?: React.ReactNode;
  readonly icon?: React.ReactNode;
  readonly tone?: StatCardTone;
  readonly onClick?: () => void;
  readonly className?: string;
}

const TONE_CARD_CLASSES: Readonly<Record<StatCardTone, string>> = {
  default: '',
  healthy: '',
  warning: 'border-status-warning-border',
  critical: 'border-status-critical-border',
};

const TONE_ICON_CLASSES: Readonly<Record<StatCardTone, string>> = {
  default: 'bg-muted text-muted-foreground group-hover:text-foreground',
  healthy: 'bg-muted text-status-healthy-fg',
  warning: 'bg-muted text-status-warning-fg',
  critical: 'bg-muted text-status-critical-fg',
};

export function StatCard({
  title,
  value,
  subtitle,
  icon,
  tone = 'default',
  onClick,
  className,
}: StatCardProps) {
  const handleKeyDown = onClick
    ? (e: React.KeyboardEvent<HTMLDivElement>) => {
        if (e.target !== e.currentTarget) {
          return;
        }
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          onClick();
        }
      }
    : undefined;

  const handleClick = onClick
    ? (e: React.MouseEvent<HTMLDivElement>) => {
        const target = e.target as HTMLElement | null;
        if (
          target &&
          target.closest('button, a, input, select, textarea, [role="button"]') &&
          target.closest('button, a, input, select, textarea, [role="button"]') !== e.currentTarget
        ) {
          return;
        }
        onClick();
      }
    : undefined;

  return (
    <Card
      role={onClick ? 'button' : undefined}
      tabIndex={onClick ? 0 : undefined}
      onClick={handleClick}
      onKeyDown={handleKeyDown}
      className={cn(
        'group relative overflow-hidden transition-colors hover:border-foreground/20',
        TONE_CARD_CLASSES[tone],
        onClick &&
          'cursor-pointer focus-visible:ring-1 focus-visible:ring-ring focus-visible:outline-none',
        className,
      )}
    >
      <CardContent className="flex items-center gap-3 p-4">
        {icon ? (
          <div
            className={cn(
              'flex h-9 w-9 shrink-0 items-center justify-center rounded-lg transition-colors [&_svg]:size-[18px]',
              TONE_ICON_CLASSES[tone],
            )}
          >
            {icon}
          </div>
        ) : null}
        <div className="min-w-0 flex-1">
          <div className="truncate text-xs font-medium text-muted-foreground">{title}</div>
          <div className="mt-0.5 text-2xl font-semibold leading-tight tracking-tight text-foreground tabular-nums">
            {value}
          </div>
          {subtitle ? (
            <div className="mt-0.5 truncate text-xs text-muted-foreground">{subtitle}</div>
          ) : null}
        </div>
      </CardContent>
    </Card>
  );
}
