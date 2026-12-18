import type { ReactNode } from 'react';

export interface FormSectionProps {
  readonly title: string;
  readonly description?: string;
  readonly actions?: ReactNode;
  readonly footer?: ReactNode;
  readonly children: ReactNode;
}

/**
 * Full-width bordered section card aligned edge-to-edge with workspace headers and tables.
 */
export function FormSection({ title, description, actions, footer, children }: FormSectionProps) {
  return (
    <section className="overflow-hidden rounded-lg border border-input bg-card shadow-2xs">
      <div className="flex flex-wrap items-center justify-between gap-3 border-b border-input bg-muted/40 px-6 py-3">
        <div className="space-y-0.5">
          <h3 className="text-sm font-medium text-foreground">{title}</h3>
          {description ? (
            <p className="text-xs leading-relaxed text-muted-foreground">{description}</p>
          ) : null}
        </div>
        {actions ? <div className="flex items-center gap-2">{actions}</div> : null}
      </div>
      <div className="space-y-5 p-6">{children}</div>
      {footer ? (
        <div className="flex items-center justify-end gap-2.5 border-t border-input bg-muted/30 px-6 py-3">
          {footer}
        </div>
      ) : null}
    </section>
  );
}
