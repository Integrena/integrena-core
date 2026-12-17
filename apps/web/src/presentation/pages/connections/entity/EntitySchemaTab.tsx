import {
  Badge,
  DataTable,
  DataTableColumnHeader,
  FormSection,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Table2 } from 'lucide-react';
import React, { useMemo } from 'react';
import type { ConnectionEntityConfig } from '../../../../domain';
import { ReadOnlyFieldGrid } from '../../../shared';
import type { ParsedSchemaField } from './entity-helpers';

export interface EntitySchemaTabProps {
  readonly entity: ConnectionEntityConfig;
  readonly primaryKey: string | null;
  readonly cursorField: string | null;
  readonly fields: readonly ParsedSchemaField[];
}

export function EntitySchemaTab({
  entity,
  primaryKey,
  cursorField,
  fields,
}: EntitySchemaTabProps): React.JSX.Element {
  const schemaColumns = useMemo<ColumnDef<ParsedSchemaField>[]>(
    () => [
      {
        accessorKey: 'name',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Field" />,
        cell: ({ row }) => (
          <span className="font-mono text-sm font-medium text-foreground">
            {row.original.name}
          </span>
        ),
      },
      {
        accessorKey: 'fieldType',
        header: 'Type',
        cell: ({ row }) => (
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.fieldType}
          </Badge>
        ),
      },
      {
        accessorKey: 'nullable',
        header: 'Nullable',
        cell: ({ row }) => (
          <span className="text-sm text-muted-foreground">
            {row.original.nullable ? 'Yes' : 'No'}
          </span>
        ),
      },
      {
        id: 'keyRole',
        header: 'Key',
        cell: ({ row }) => (
          <div className="flex items-center gap-1.5">
            {row.original.isPrimaryKey ? (
              <StatusBadge label="Primary Key" tone={StatusTone.REPLAY} />
            ) : null}
            {row.original.isCursorField ? (
              <StatusBadge label="Cursor" tone={StatusTone.HEALTHY} />
            ) : null}
            {!row.original.isPrimaryKey && !row.original.isCursorField ? (
              <span className="text-xs text-muted-foreground">—</span>
            ) : null}
          </div>
        ),
      },
    ],
    [],
  );

  return (
    <div className="space-y-5">
      <FormSection title="Schema Overview">
        <ReadOnlyFieldGrid
          items={[
            {
              key: 'primaryKey',
              label: 'Primary Key',
              value: <span className="font-mono text-sm">{primaryKey ?? 'Not specified'}</span>,
            },
            {
              key: 'cursorField',
              label: 'Cursor Field',
              value: <span className="font-mono text-sm">{cursorField ?? 'Not specified'}</span>,
            },
            {
              key: 'canonicalType',
              label: 'Canonical Type',
              value: <span className="font-mono text-sm">{entity.canonicalEntityType}</span>,
            },
            {
              key: 'fieldCount',
              label: 'Schema Fields',
              value: <span className="font-mono text-sm">{fields.length}</span>,
            },
          ]}
        />
      </FormSection>

      <DataTable
        variant="grid"
        density="compact"
        maxHeight="none"
        columns={schemaColumns}
        data={fields}
        getRowId={(f) => f.name}
        ariaLabel={`${entity.sourceEntityName} schema fields`}
        emptyIcon={<Table2 aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No schema fields discovered yet"
      />
    </div>
  );
}
