import { Card, CardContent } from '@integrena/ui';
import { ShieldAlert } from 'lucide-react';
import React from 'react';

export interface AccessRestrictedCardProps {
  readonly requiredCapability: string;
  readonly title?: string;
  readonly description?: string;
}

export function AccessRestrictedCard({
  requiredCapability,
  title = 'Access Restricted by Utility Cell Policy',
  description = 'Your operator role does not hold the required capability for this protected NERC CIP resource.',
}: AccessRestrictedCardProps): React.JSX.Element {
  return (
    <Card className="border-status-warning-border bg-status-warning-bg/40">
      <CardContent className="flex flex-col items-start gap-3 p-6 sm:flex-row sm:items-center">
        <div className="flex h-10 w-10 shrink-0 items-center justify-center rounded-lg border border-status-warning-border bg-status-warning-bg text-status-warning-fg">
          <ShieldAlert aria-hidden="true" className="h-5 w-5" />
        </div>
        <div className="space-y-1">
          <h2 className="text-base font-semibold text-foreground">{title}</h2>
          <p className="text-sm text-muted-foreground">{description}</p>
          <p className="text-xs text-muted-foreground">
            Required capability:{' '}
            <code className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-foreground">
              {requiredCapability}
            </code>
          </p>
        </div>
      </CardContent>
    </Card>
  );
}
