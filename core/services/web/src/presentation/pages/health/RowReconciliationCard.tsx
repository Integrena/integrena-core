import { Card, CardContent, CardHeader, CardTitle, StatusBadge, StatusTone } from '@integrena/ui';
import { AlertTriangle, CheckCircle2 } from 'lucide-react';
import React from 'react';
import type { HealthOverview } from '../../../domain';
import { formatInteger } from '../../shared';

export interface RowReconciliationCardProps {
  readonly overview: HealthOverview;
}

export function RowReconciliationCard({ overview }: RowReconciliationCardProps): React.JSX.Element {
  const accountedRows =
    overview.validRows24h + overview.quarantinedRows24h + overview.duplicateRows24h;
  const isZeroLossBalanced = overview.rawRows24h === accountedRows;

  const totalBarBase = Math.max(overview.rawRows24h, accountedRows, 1);
  const validPct = Math.min(100, (overview.validRows24h / totalBarBase) * 100);
  const quarPct = Math.min(100 - validPct, (overview.quarantinedRows24h / totalBarBase) * 100);
  const dupPct = Math.min(
    100 - validPct - quarPct,
    (overview.duplicateRows24h / totalBarBase) * 100,
  );

  return (
    <Card className="lg:col-span-2">
      <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-2 pb-3">
        <CardTitle className="flex items-center gap-2 text-sm font-semibold">
          {isZeroLossBalanced ? (
            <CheckCircle2 aria-hidden="true" className="h-4 w-4 text-status-healthy-fg" />
          ) : (
            <AlertTriangle aria-hidden="true" className="h-4 w-4 text-status-critical-fg" />
          )}
          <span>24-Hour Row Reconciliation</span>
        </CardTitle>
        <StatusBadge
          label={isZeroLossBalanced ? 'ZERO-LOSS BALANCED' : 'DISCREPANCY DETECTED'}
          tone={isZeroLossBalanced ? StatusTone.HEALTHY : StatusTone.CRITICAL}
        />
      </CardHeader>
      <CardContent className="space-y-4">
        <div
          role="img"
          aria-label="Row reconciliation distribution bar"
          className="flex h-2.5 w-full overflow-hidden rounded-full bg-muted"
        >
          {validPct > 0 ? (
            <div
              style={{ width: `${validPct}%` }}
              className="bg-success transition-all"
              title={`Validated: ${formatInteger(overview.validRows24h)}`}
            />
          ) : null}
          {quarPct > 0 ? (
            <div
              style={{ width: `${quarPct}%` }}
              className="bg-warning transition-all"
              title={`Quarantined: ${formatInteger(overview.quarantinedRows24h)}`}
            />
          ) : null}
          {dupPct > 0 ? (
            <div
              style={{ width: `${dupPct}%` }}
              className="bg-muted-foreground/40 transition-all"
              title={`Duplicates: ${formatInteger(overview.duplicateRows24h)}`}
            />
          ) : null}
        </div>

        <div className="grid grid-cols-2 gap-3 text-xs sm:grid-cols-4">
          <div className="space-y-0.5">
            <div className="text-muted-foreground">Received</div>
            <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
              {formatInteger(overview.rawRows24h)}
            </div>
          </div>
          <div className="space-y-0.5">
            <div className="flex items-center gap-1.5 text-muted-foreground">
              <span aria-hidden="true" className="h-2 w-2 rounded-full bg-success" />
              <span>Validated</span>
            </div>
            <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
              {formatInteger(overview.validRows24h)}
            </div>
          </div>
          <div className="space-y-0.5">
            <div className="flex items-center gap-1.5 text-muted-foreground">
              <span aria-hidden="true" className="h-2 w-2 rounded-full bg-warning" />
              <span>Quarantined</span>
            </div>
            <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
              {formatInteger(overview.quarantinedRows24h)}
            </div>
          </div>
          <div className="space-y-0.5">
            <div className="flex items-center gap-1.5 text-muted-foreground">
              <span aria-hidden="true" className="h-2 w-2 rounded-full bg-muted-foreground/40" />
              <span>Duplicates</span>
            </div>
            <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
              {formatInteger(overview.duplicateRows24h)}
            </div>
          </div>
        </div>
      </CardContent>
    </Card>
  );
}
