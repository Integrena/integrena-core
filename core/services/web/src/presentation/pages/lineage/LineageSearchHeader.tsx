import {
  Alert,
  AlertDescription,
  AlertTitle,
  Button,
  Card,
  CardContent,
  Input,
  Skeleton,
  StatusBadge,
} from '@integrena/ui';
import type { ApiProblem } from '@integrena/ui/network';
import { FileSearch, Search } from 'lucide-react';
import React from 'react';
import type { LineageSearchResult } from '../../../domain';
import { ApiProblemBanner, mapOpsStatusTone } from '../../shared';
import { diagnosisBoxClasses, DiagnosisIcon } from './lineage-view-helpers';

export interface LineageSearchControlsProps {
  readonly inputValue: string;
  readonly submittedQuery: string;
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onInputChange: (next: string) => void;
  readonly onSubmit: (event: React.FormEvent<HTMLFormElement>) => void;
  readonly onRetry: () => void;
}

export function LineageSearchControls({
  inputValue,
  submittedQuery,
  isLoading,
  problem,
  onInputChange,
  onSubmit,
  onRetry,
}: LineageSearchControlsProps): React.JSX.Element {
  return (
    <>
      <form
        onSubmit={onSubmit}
        className="flex flex-col gap-2 rounded-lg border border-border bg-card p-3 shadow-2xs focus-within:ring-2 focus-within:ring-ring sm:flex-row sm:items-center"
      >
        <div className="relative flex-1">
          <Search
            aria-hidden="true"
            className="pointer-events-none absolute top-1/2 left-3 h-4 w-4 -translate-y-1/2 text-muted-foreground"
          />
          <Input
            aria-label="Search lineage identifier"
            className="border-0 bg-transparent pl-9 font-mono text-sm shadow-none focus-visible:ring-0"
            placeholder="Enter Meter Serial (M-100), Batch ID (ig_bat_...), Correlation ID, or Event ID…"
            value={inputValue}
            onChange={(event) => onInputChange(event.target.value)}
          />
        </div>
        <Button type="submit" size="sm" disabled={!inputValue.trim()} className="shrink-0">
          Search Lineage
        </Button>
      </form>

      <ApiProblemBanner problem={problem} onRetry={onRetry} titlePrefix="Lineage Lookup Failed" />

      {submittedQuery.trim().length === 0 ? (
        <Card className="rounded-lg border-dashed">
          <CardContent className="flex flex-col items-center gap-3 py-14 text-center">
            <div className="flex h-11 w-11 items-center justify-center rounded-lg bg-muted text-muted-foreground">
              <FileSearch aria-hidden="true" className="h-5 w-5" />
            </div>
            <p className="max-w-lg text-sm text-muted-foreground">
              Enter a utility identifier above (or press{' '}
              <kbd className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-xs text-foreground">
                Cmd+K
              </kbd>
              ) to inspect end-to-end record lineage across ingestion, validation, quarantine, and
              outbound delivery.
            </p>
          </CardContent>
        </Card>
      ) : isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-24 rounded-lg" />
          <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
            {Array.from({ length: 4 }, (_, idx) => (
              <Skeleton key={idx} className="h-20 rounded-lg" />
            ))}
          </div>
          <Skeleton className="h-44 rounded-lg" />
        </div>
      ) : null}
    </>
  );
}

export function LineageDiagnosisBanner({
  diagnosis,
}: {
  readonly diagnosis: LineageSearchResult['diagnosis'];
}): React.JSX.Element {
  return (
    <Alert className={`rounded-lg ${diagnosisBoxClasses(diagnosis.severity)}`}>
      <DiagnosisIcon severity={diagnosis.severity} />
      <AlertTitle className="flex flex-wrap items-center justify-between gap-2 font-semibold">
        <span>{diagnosis.headline}</span>
        <StatusBadge label={diagnosis.severity} tone={mapOpsStatusTone(diagnosis.severity)} />
      </AlertTitle>
      <AlertDescription className="mt-1.5 text-sm">{diagnosis.remediationHint}</AlertDescription>
    </Alert>
  );
}
