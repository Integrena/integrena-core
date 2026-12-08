import {
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  formatUtcTimestamp,
  PageHeader,
  Skeleton,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import { Cable, RefreshCw, ShieldCheck } from 'lucide-react';
import React from 'react';
import { useConnectionsHealth } from '../../application';
import { CertExpiryStatus } from '../../domain';
import { ApiProblemBanner, mapCircuitBreakerTone, mapOpsStatusTone } from '../shared';

export function ConnectionsHealthPage(): React.JSX.Element {
  const connectionsQuery = useConnectionsHealth();
  const items = connectionsQuery.data ?? [];

  return (
    <div className="space-y-6">
      <PageHeader
        title="Connections & mTLS Certificate Health"
        description="HES, MDM, OMS, and CIS endpoint reachability, circuit breaker states, and proactive X.509 certificate expiry monitoring."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={connectionsQuery.isFetching}
            onClick={() => void connectionsQuery.refetch()}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${connectionsQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={connectionsQuery.problem}
        onRetry={() => void connectionsQuery.refetch()}
        titlePrefix="Connection Health Probe Failed"
      />

      {connectionsQuery.isLoading ? (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
          {Array.from({ length: 4 }, (_, idx) => (
            <Skeleton key={idx} className="h-44 rounded-xl" />
          ))}
        </div>
      ) : items.length === 0 ? (
        <Card>
          <CardContent className="flex flex-col items-center gap-2 py-14 text-center">
            <Cable aria-hidden="true" className="h-6 w-6 text-muted-foreground" />
            <p className="text-sm font-medium text-foreground">No connections configured</p>
            <p className="text-xs text-muted-foreground">
              Define utility HES/MDM/OMS endpoints in your GitOps connection manifest.
            </p>
          </CardContent>
        </Card>
      ) : (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
          {items.map((conn) => (
            <Card key={conn.connectionId}>
              <CardHeader className="flex flex-row flex-wrap items-start justify-between gap-2 pb-3">
                <div className="space-y-1">
                  <CardTitle className="flex items-center gap-2 text-base">
                    <Cable aria-hidden="true" className="h-4 w-4 text-primary" />
                    <span>{conn.name}</span>
                  </CardTitle>
                  <div className="flex flex-wrap items-center gap-1.5 font-mono text-xs text-muted-foreground">
                    <span>{conn.vendor}</span>
                    <span>·</span>
                    <span>{conn.protocol}</span>
                  </div>
                </div>
                <div className="flex flex-wrap items-center gap-1.5">
                  <StatusBadge
                    label={conn.reachable ? 'REACHABLE' : 'UNREACHABLE'}
                    tone={conn.reachable ? StatusTone.HEALTHY : StatusTone.CRITICAL}
                  />
                  <StatusBadge
                    label={`CB: ${conn.circuitState}`}
                    tone={mapCircuitBreakerTone(conn.circuitState)}
                  />
                </div>
              </CardHeader>
              <CardContent className="space-y-3 text-xs">
                <div className="rounded-md border border-border bg-muted/40 px-3 py-2 font-mono text-[11px] break-all text-foreground">
                  {conn.endpointUrl}
                </div>

                <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-border bg-card p-3">
                  <div className="flex items-center gap-2">
                    <ShieldCheck aria-hidden="true" className="h-4 w-4 text-muted-foreground" />
                    <div>
                      <div className="font-medium text-foreground">mTLS X.509 Certificate</div>
                      <div className="font-mono text-[11px] text-muted-foreground">
                        {conn.certSubject ?? 'No client certificate configured'}
                      </div>
                    </div>
                  </div>
                  <div className="flex flex-col items-end gap-1">
                    <StatusBadge
                      label={
                        conn.certStatus === CertExpiryStatus.NOT_CONFIGURED
                          ? 'NO CERT'
                          : conn.certDaysRemaining !== null
                            ? `${conn.certStatus} (${conn.certDaysRemaining}d)`
                            : conn.certStatus
                      }
                      tone={mapOpsStatusTone(conn.certStatus)}
                    />
                    {conn.certExpiresAtUtc ? (
                      <span className="font-mono text-[11px] text-muted-foreground">
                        Expires {formatUtcTimestamp(conn.certExpiresAtUtc)}
                      </span>
                    ) : null}
                  </div>
                </div>

                {conn.detail ? (
                  <p className="text-xs text-muted-foreground">{conn.detail}</p>
                ) : null}
              </CardContent>
            </Card>
          ))}
        </div>
      )}
    </div>
  );
}
