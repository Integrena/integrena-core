import { Button, Input, Label } from '@integrena/ui';
import { AlertCircle, Zap } from 'lucide-react';
import React, { type FormEvent, useId, useState } from 'react';

const EMAIL_PATTERN = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

export function EmailFirstSignInView({
  authError,
  onContinue,
}: {
  readonly authError: string | null;
  readonly onContinue: (email: string) => Promise<void>;
}): React.JSX.Element {
  const emailInputId = useId();
  const errorMessageId = useId();
  const [email, setEmail] = useState('');
  const [validationError, setValidationError] = useState<string | null>(null);
  const [isSubmitting, setIsSubmitting] = useState(false);

  const displayedError = validationError ?? authError;

  const handleSubmit = async (event: FormEvent<HTMLFormElement>): Promise<void> => {
    event.preventDefault();
    const trimmed = email.trim();
    if (!EMAIL_PATTERN.test(trimmed)) {
      setValidationError('Enter a valid work email address.');
      return;
    }
    setValidationError(null);
    setIsSubmitting(true);
    try {
      await onContinue(trimmed);
    } catch (error) {
      setValidationError(
        error instanceof Error ? error.message : 'Unable to start sign-in redirect.',
      );
    } finally {
      setIsSubmitting(false);
    }
  };

  return (
    <main className="flex min-h-screen flex-col items-center justify-center bg-muted/40 px-4">
      <div className="w-full max-w-md rounded-2xl border border-border bg-card p-8 shadow-sm">
        <div className="mx-auto mb-6 flex h-12 w-12 items-center justify-center rounded-xl bg-gradient-to-br from-primary to-brand-ink text-primary-foreground shadow-md shadow-primary/20">
          <Zap aria-hidden="true" className="h-6 w-6" />
        </div>

        <div className="mb-6 text-center">
          <h1 className="text-2xl font-bold tracking-tight text-foreground">
            Sign in to Integrena
          </h1>
        </div>

        <form onSubmit={(event) => void handleSubmit(event)} noValidate className="space-y-4">
          <div className="space-y-1.5 text-left">
            <Label htmlFor={emailInputId} className="text-sm font-medium text-foreground">
              Work email
            </Label>
            <Input
              id={emailInputId}
              name="email"
              type="email"
              inputMode="email"
              autoComplete="username email"
              autoCapitalize="none"
              autoCorrect="off"
              spellCheck={false}
              required
              disabled={isSubmitting}
              value={email}
              onChange={(event) => {
                setEmail(event.target.value);
                if (validationError) setValidationError(null);
              }}
              placeholder="name@company.com"
              aria-invalid={Boolean(displayedError)}
              aria-describedby={displayedError ? errorMessageId : undefined}
              className="h-11 rounded-xl px-3.5 text-sm"
            />
          </div>

          {displayedError ? (
            <p
              id={errorMessageId}
              role="alert"
              className="flex items-start gap-2 rounded-lg border border-status-critical-border bg-status-critical-bg px-3 py-2 text-left text-xs font-medium text-status-critical-fg"
            >
              <AlertCircle aria-hidden="true" className="mt-0.5 h-3.5 w-3.5 shrink-0" />
              <span>{displayedError}</span>
            </p>
          ) : null}

          <Button
            type="submit"
            disabled={isSubmitting}
            className="h-11 w-full rounded-xl text-sm font-semibold shadow-sm"
          >
            {isSubmitting ? 'Continuing...' : 'Continue'}
          </Button>
        </form>
      </div>
    </main>
  );
}
