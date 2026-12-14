import { ArrowLeft } from 'lucide-react';
import * as React from 'react';
import { cn } from '../../lib/utils';
import { Button } from './button';

export interface PageHeaderBackButton {
  readonly label: string;
  readonly onClick: () => void;
}

export interface PageHeaderProps {
  readonly title: React.ReactNode;
  readonly description?: React.ReactNode;
  readonly actions?: React.ReactNode;
  readonly backButton?: PageHeaderBackButton;
  readonly className?: string;
}

export function PageHeader({
  title,
  description,
  actions,
  backButton,
  className,
}: PageHeaderProps) {
  return (
    <div className={cn('flex flex-col gap-3 sm:flex-row sm:items-start sm:justify-between sm:gap-4', className)}>
      <div className="flex min-w-0 items-start gap-2.5">
        {backButton ? (
          <Button
            type="button"
            variant="ghost"
            size="icon"
            aria-label={backButton.label}
            title={backButton.label}
            onClick={backButton.onClick}
            className="-ml-2 mt-0.5 h-8 w-8 shrink-0 text-muted-foreground hover:text-foreground"
          >
            <ArrowLeft aria-hidden="true" className="h-4 w-4" />
          </Button>
        ) : null}
        <div className="min-w-0">
          <h1 className="text-2xl font-semibold tracking-tight text-foreground">{title}</h1>
          {description ? <p className="mt-1 text-sm text-muted-foreground">{description}</p> : null}
        </div>
      </div>
      {actions ? <div className="flex shrink-0 flex-wrap items-center gap-2">{actions}</div> : null}
    </div>
  );
}
