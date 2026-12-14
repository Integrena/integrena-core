import {
  Badge,
  Button,
  DataTable,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef, OnChangeFn, PaginationState } from '@tanstack/react-table';
import { Database, Lock, X } from 'lucide-react';
import React, { useMemo } from 'react';
import {
  type DataEntityColumn,
  DataEntityStorageTier,
  EntityColumnDataType,
  KnownDataEntityKey,
} from '../../domain';
import type { CockpitNavigateFn } from './navigation';
import { mapOpsStatusTone } from './status-mapping';

export interface EntityRecordsGridProps {
  readonly entityKey: string;
  readonly entityLabel: string;
  readonly primaryKey: string;
  readonly storageTier?: string;
  readonly columns: readonly DataEntityColumn[];
  readonly piiMasked?: boolean;
  readonly rows: readonly Readonly<Record<string, unknown>>[];
  readonly totalCount: number;
  readonly isLoading: boolean;
  readonly pagination: PaginationState;
  readonly onPaginationChange: OnChangeFn<PaginationState>;
  readonly searchValue: string;
  readonly onSearchChange: (value: string) => void;
  readonly batchIdFilter?: string;
  readonly onClearBatchFilter?: () => void;
  readonly filterResetKey: string;
  readonly ariaLabel: string;
  readonly onNavigate: CockpitNavigateFn;
  readonly onRecordSelect?: (recordId: string, row: Readonly<Record<string, unknown>>) => void;
}

const STICKY_PK_HEADER_CLASS =
  'sticky left-0 z-20 bg-muted shadow-[1px_0_0_0_var(--border)]';
const STICKY_PK_CELL_CLASS =
  'sticky left-0 z-[1] bg-card group-hover:bg-muted shadow-[1px_0_0_0_var(--border)]';

function EmptyCell(): React.JSX.Element {
  return <span className="font-mono text-xs text-muted-foreground">—</span>;
}

function formatCompactUtc(raw: string): string {
  const parsed = new Date(raw);
  if (Number.isNaN(parsed.getTime())) return raw;
  return parsed.toISOString().replace('T', ' ').slice(0, 19);
}

function renderCellBySchema(
  value: unknown,
  col: DataEntityColumn,
): React.JSX.Element {
  if (value === null || value === undefined || value === '') {
    return <EmptyCell />;
  }

  if (col.primary) {
    return (
      <span className="font-mono text-sm font-semibold text-foreground">
        {String(value)}
      </span>
    );
  }

  if (col.dataType === EntityColumnDataType.BOOLEAN && typeof value === 'boolean') {
    return (
      <StatusBadge
        label={value ? 'Yes' : 'No'}
        tone={value ? StatusTone.HEALTHY : StatusTone.NEUTRAL}
      />
    );
  }

  if (col.dataType === EntityColumnDataType.BADGE) {
    const label = String(value);
    return <StatusBadge label={label} tone={mapOpsStatusTone(label)} />;
  }

  if (col.dataType === EntityColumnDataType.ENUM) {
    return (
      <Badge variant="outline" className="font-mono text-xs font-normal text-muted-foreground">
        {String(value)}
      </Badge>
    );
  }

  if (
    col.dataType === EntityColumnDataType.NUMBER ||
    col.dataType === EntityColumnDataType.INTEGER
  ) {
    const num = typeof value === 'number' ? value : Number(String(value));
    if (Number.isFinite(num)) {
      return (
        <span className="font-mono text-sm tabular-nums text-foreground">
          {num.toLocaleString(
            undefined,
            col.dataType === EntityColumnDataType.INTEGER
              ? { maximumFractionDigits: 0 }
              : { maximumFractionDigits: 4 },
          )}
        </span>
      );
    }
  }

  if (col.dataType === EntityColumnDataType.TIMESTAMP) {
    return (
      <span className="font-mono text-xs text-muted-foreground">
        {formatCompactUtc(String(value))}
      </span>
    );
  }

  if (typeof value === 'boolean') {
    return <span className="text-sm text-foreground">{value ? 'Yes' : 'No'}</span>;
  }

  if (typeof value === 'object') {
    const raw = JSON.stringify(value);
    return (
      <span
        className="block max-w-[220px] truncate font-mono text-xs text-muted-foreground"
        title={raw}
      >
        {raw}
      </span>
    );
  }

  return (
    <span className={col.pii ? 'font-mono text-sm text-foreground' : 'text-sm text-foreground'}>
      {String(value)}
    </span>
  );
}

export function EntityRecordsGrid({
  entityKey,
  entityLabel,
  primaryKey,
  storageTier = DataEntityStorageTier.POSTGRES,
  columns,
  piiMasked = false,
  rows,
  totalCount,
  isLoading,
  pagination,
  onPaginationChange,
  searchValue,
  onSearchChange,
  batchIdFilter,
  onClearBatchFilter,
  filterResetKey,
  ariaLabel,
  onNavigate,
  onRecordSelect,
}: EntityRecordsGridProps): React.JSX.Element {
  const tableColumns = useMemo<ColumnDef<Readonly<Record<string, unknown>>>[]>(() => {
    const visibleSchemaCols = columns.filter((col) => !col.hiddenByDefault);
    return visibleSchemaCols.map((col, idx) => {
      const isSticky = col.primary || (idx === 0 && !visibleSchemaCols.some((c) => c.primary));
      const isRightAligned =
        col.dataType === EntityColumnDataType.NUMBER ||
        col.dataType === EntityColumnDataType.INTEGER;

      return {
        id: col.key,
        accessorFn: (row) => row[col.key],
        header: () => (
          <div className="inline-flex items-center gap-1.5">
            <span>{col.label}</span>
            {col.primary ? (
              <span className="rounded bg-primary/10 px-1.5 py-0.5 font-mono text-xs font-medium text-brand-ink">
                PK
              </span>
            ) : null}
            {col.pii && piiMasked ? (
              <Lock
                role="img"
                aria-label="Masked protected field"
                className="h-3 w-3 text-status-warning-fg"
              />
            ) : null}
          </div>
        ),
        meta: {
          ...(isSticky
            ? {
                headerClassName: STICKY_PK_HEADER_CLASS,
                cellClassName: STICKY_PK_CELL_CLASS,
              }
            : {}),
          ...(!isSticky && isRightAligned
            ? { headerClassName: 'text-right', cellClassName: 'text-right' }
            : {}),
        },
        cell: ({ row }) => renderCellBySchema(row.original[col.key], col),
      };
    });
  }, [columns, piiMasked]);

  const isLakehouseParquet = storageTier === DataEntityStorageTier.LAKEHOUSE_PARQUET;
  const hasBatchChip = Boolean(batchIdFilter && batchIdFilter.trim().length > 0);

  return (
    <DataTable
      variant="grid"
      density="compact"
      maxHeight="560px"
      columns={tableColumns}
      data={rows}
      getRowId={(row) => {
        const idVal = row['id'] ?? row[primaryKey];
        if (typeof idVal === 'string' && idVal.trim().length > 0) {
          return idVal;
        }
        if (typeof idVal === 'number' && Number.isFinite(idVal)) {
          return String(idVal);
        }
        return JSON.stringify(row);
      }}
      ariaLabel={ariaLabel}
      manualPagination
      pagination={pagination}
      onPaginationChange={onPaginationChange}
      totalRowCount={totalCount}
      filterResetKey={filterResetKey}
      searchValue={searchValue}
      onSearchChange={onSearchChange}
      searchPlaceholder={`Search ${entityLabel.toLowerCase()}...`}
      searchAriaLabel={`Search ${entityLabel.toLowerCase()}`}
      hasActiveFilters={searchValue.trim().length > 0 || hasBatchChip}
      onClearFilters={() => {
        onSearchChange('');
        onClearBatchFilter?.();
      }}
      filterSlot={
        hasBatchChip ? (
          <div className="inline-flex items-center gap-1.5 rounded-md border border-border bg-muted/60 px-2.5 py-1 text-xs">
            <span className="text-muted-foreground">Batch:</span>
            <span className="font-mono font-medium text-foreground">{batchIdFilter}</span>
            {onClearBatchFilter ? (
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                aria-label="Clear batch filter"
                onClick={onClearBatchFilter}
                className="h-4 w-4 text-muted-foreground hover:text-foreground"
              >
                <X aria-hidden="true" className="h-3 w-3" />
              </Button>
            ) : null}
          </div>
        ) : undefined
      }
      onRowClick={(row) => {
        if (isLakehouseParquet || entityKey === KnownDataEntityKey.INTERVAL_READINGS) {
          const serial = row['meter_serial'];
          if (typeof serial === 'string' && serial.trim().length > 0) {
            onNavigate({ to: '/lineage', q: serial.trim() });
          }
          return;
        }
        const rawId = row['id'] ?? row[primaryKey];
        const recordId = typeof rawId === 'string' ? rawId : String(rawId ?? '');
        if (recordId) {
          if (onRecordSelect) {
            onRecordSelect(recordId, row);
          } else {
            onNavigate({
              to: '/explorer/$entityKey/$recordId',
              entityKey,
              recordId,
            });
          }
        }
      }}
      emptyIcon={<Database aria-hidden="true" className="h-6 w-6" />}
      emptyTitle={`No ${entityLabel.toLowerCase()} synced yet`}
      noMatchesTitle="No matching records found"
      isLoading={isLoading}
    />
  );
}
