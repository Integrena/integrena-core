import {
  FormSection,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import React from 'react';
import type { ConnectionHealthItem, ConnectionSpec } from '../../../domain';
import { mapCircuitBreakerTone, mapOpsStatusTone, ReadOnlyFieldGrid } from '../../shared';

export interface ConnectionMetadataHealthSectionProps {
  readonly conn: ConnectionSpec;
  readonly health: ConnectionHealthItem | null;
}

export function ConnectionMetadataHealthSection({
  conn,
  health,
}: ConnectionMetadataHealthSectionProps): React.JSX.Element {
  return (
    <FormSection title="Metadata & Health">
      <ReadOnlyFieldGrid
        items={[
          {
            key: 'vendor',
            label: 'Connector',
            value: <span className="font-mono text-sm">{conn.vendor}</span>,
          },
          { key: 'category', label: 'Category', value: conn.category },
          {
            key: 'protocol',
            label: 'Protocol',
            value: <span className="font-mono text-sm">{conn.protocol}</span>,
          },
          {
            key: 'slug',
            label: 'Slug',
            value: <span className="font-mono text-sm">{conn.slug}</span>,
          },
          {
            key: 'lastTested',
            label: 'Last Tested',
            value: conn.lastTestedAtUtc ? (
              <span
                title={formatUtcTimestamp(conn.lastTestedAtUtc)}
                className="font-mono text-sm tabular-nums"
              >
                {formatLocalTimestamp(conn.lastTestedAtUtc)}
              </span>
            ) : (
              <span className="text-sm">Never</span>
            ),
          },
          ...(health
            ? [
                {
                  key: 'certificate',
                  label: 'Client Certificate',
                  value: (
                    <StatusBadge
                      label={
                        health.certDaysRemaining !== null
                          ? `${health.certStatus} (${health.certDaysRemaining}d)`
                          : health.certStatus
                      }
                      tone={mapOpsStatusTone(health.certStatus)}
                    />
                  ),
                },
                {
                  key: 'circuit',
                  label: 'Circuit Breaker',
                  value: (
                    <StatusBadge
                      label={health.circuitState}
                      tone={mapCircuitBreakerTone(health.circuitState)}
                    />
                  ),
                },
              ]
            : []),
        ]}
      />
    </FormSection>
  );
}
