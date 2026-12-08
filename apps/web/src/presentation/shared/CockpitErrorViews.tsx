import { Button, Card, CardContent, CardHeader, CardTitle } from '@integrena/ui';
import { AlertCircle, Compass, RefreshCw } from 'lucide-react';
import React from 'react';

export function CockpitNotFoundView({
  onReturnHome,
}: {
  readonly onReturnHome?: () => void;
}): React.JSX.Element {
  return (
    <div className="flex min-h-[60vh] items-center justify-center p-6">
      <Card className="w-full max-w-md">
        <CardHeader>
          <CardTitle className="flex items-center gap-2 text-base">
            <Compass aria-hidden="true" className="h-5 w-5 text-primary" />
            <span>Operational View Not Found</span>
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-4 text-sm text-muted-foreground">
          <p>The requested Energy Operations Cockpit route does not exist.</p>
          <Button
            type="button"
            onClick={() => {
              if (onReturnHome) {
                onReturnHome();
              } else {
                window.location.assign('/');
              }
            }}
          >
            Return to Grid Integration Health
          </Button>
        </CardContent>
      </Card>
    </div>
  );
}

export function CockpitErrorBoundary({
  error,
  reset,
}: {
  readonly error: unknown;
  readonly reset?: () => void;
}): React.JSX.Element {
  const message =
    error instanceof Error ? error.message : 'An unexpected error occurred in the cockpit view.';
  return (
    <div className="flex min-h-[60vh] items-center justify-center p-6">
      <Card className="w-full max-w-lg border-status-critical-border">
        <CardHeader>
          <CardTitle className="flex items-center gap-2 text-base text-status-critical-fg">
            <AlertCircle aria-hidden="true" className="h-5 w-5" />
            <span>Cockpit View Encountered an Unexpected Error</span>
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-4 text-sm">
          <p className="rounded-md border border-border bg-muted/40 p-3 font-mono text-xs text-foreground">
            {message}
          </p>
          <div className="flex flex-wrap gap-2">
            {reset ? (
              <Button type="button" variant="outline" onClick={reset} className="gap-1.5">
                <RefreshCw aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Retry View</span>
              </Button>
            ) : null}
            <Button type="button" onClick={() => window.location.assign('/')}>
              Return to Grid Health
            </Button>
          </div>
        </CardContent>
      </Card>
    </div>
  );
}
