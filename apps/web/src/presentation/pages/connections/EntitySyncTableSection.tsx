import { Badge, DataTable } from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import React from 'react';
import type { ConnectionEntityConfig } from '../../../domain';
import type { CockpitNavigateFn } from '../../shared';

export interface EntitySyncTableSectionProps {
  readonly headingId: string;
  readonly title: string;
  readonly description: string;
  readonly connectionId: string;
  readonly entities: readonly ConnectionEntityConfig[];
  readonly columns: ColumnDef<ConnectionEntityConfig>[];
  readonly maxHeight: string;
  readonly ariaLabel: string;
  readonly emptyTitle: string;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntitySyncTableSection({
  headingId,
  title,
  description,
  connectionId,
  entities,
  columns,
  maxHeight,
  ariaLabel,
  emptyTitle,
  onNavigate,
}: EntitySyncTableSectionProps): React.JSX.Element {
  return (
    <section aria-labelledby={headingId} className="space-y-2.5">
      <div>
        <div className="flex items-center gap-2">
          <h3 id={headingId} className="text-sm font-semibold text-foreground">
            {title}
          </h3>
          <Badge variant="outline" className="font-mono text-xs tabular-nums">
            {entities.length}
          </Badge>
        </div>
        <p className="mt-0.5 text-xs text-muted-foreground">{description}</p>
      </div>
      <DataTable
        variant="grid"
        density="compact"
        maxHeight={maxHeight}
        columns={columns}
        data={entities}
        getRowId={(e) => e.id}
        ariaLabel={ariaLabel}
        emptyTitle={emptyTitle}
        getRowClassName={(row) => (row.isEnabled ? undefined : 'opacity-70')}
        onRowClick={(entity) =>
          onNavigate({
            to: '/connections/$connectionId/entities/$entityId',
            connectionId,
            entityId: entity.id,
          })
        }
      />
    </section>
  );
}
