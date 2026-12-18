import {
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  CopyableIdPill,
  DataTable,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import type { ApiProblem } from '@integrena/ui/network';
import type { ColumnDef, OnChangeFn, PaginationState } from '@tanstack/react-table';
import { AlertTriangle, Download, RotateCcw } from 'lucide-react';
import React from 'react';
import {
  type BatchManifest,
  PlatformCapability,
  QuarantineReasonCode,
  type QuarantineRow,
} from '../../../domain';
import { ApiProblemBanner, formatInteger } from '../../shared';
import { ALL_QUARANTINE_REASONS } from './quarantine-csv';

export interface QuarantineRowsCardProps {
  readonly orgUnitId: string;
  readonly selectedBatchId: string;
  readonly selectedBatch: BatchManifest | null;
  readonly quarantineRows: readonly QuarantineRow[];
  readonly totalCount: number;
  readonly columns: readonly ColumnDef<QuarantineRow, unknown>[];
  readonly pagination: PaginationState;
  readonly onPaginationChange: OnChangeFn<PaginationState>;
  readonly reasonFilter: string;
  readonly onReasonFilterChange: (next: string) => void;
  readonly isLoading: boolean;
  readonly isError: boolean;
  readonly problem: ApiProblem | null;
  readonly canOperate: boolean;
  readonly onRetry: () => void;
  readonly onExportCsv: () => void;
  readonly onOpenReprocess: () => void;
}

export function QuarantineRowsCard({
  orgUnitId,
  selectedBatchId,
  selectedBatch,
  quarantineRows,
  totalCount,
  columns,
  pagination,
  onPaginationChange,
  reasonFilter,
  onReasonFilterChange,
  isLoading,
  isError,
  problem,
  canOperate,
  onRetry,
  onExportCsv,
  onOpenReprocess,
}: QuarantineRowsCardProps): React.JSX.Element {
  return (
    <Card>
      <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-3 pb-3">
        <div className="space-y-1">
          <CardTitle className="flex flex-wrap items-center gap-2 text-base">
            <span>Quarantined Rows for</span>
            <CopyableIdPill value={selectedBatchId} />
          </CardTitle>
          {selectedBatch ? (
            <p className="text-xs text-muted-foreground">
              {formatInteger(selectedBatch.quarantinedRowCount)} quarantined rows · Payload SHA-256{' '}
              <span className="font-mono">{selectedBatch.bronzeSha256.slice(0, 16)}…</span>
            </p>
          ) : null}
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={quarantineRows.length === 0}
            onClick={onExportCsv}
            className="gap-1.5"
          >
            <Download aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Export CSV</span>
          </Button>
          <Button
            type="button"
            size="sm"
            disabled={
              !canOperate ||
              isError ||
              totalCount === 0 ||
              (selectedBatch !== null && !selectedBatch.quarantineUri)
            }
            title={
              !canOperate
                ? `Requires ${PlatformCapability.OPS_OPERATOR} capability`
                : selectedBatch !== null && !selectedBatch.quarantineUri
                  ? 'Batch has no quarantine artifact'
                  : 'Reprocess quarantined rows after fixing reference data'
            }
            onClick={onOpenReprocess}
            className="gap-1.5"
          >
            <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Reprocess Quarantine</span>
          </Button>
        </div>
      </CardHeader>
      <CardContent className="space-y-4">
        <ApiProblemBanner
          problem={problem}
          onRetry={onRetry}
          titlePrefix="Quarantine Rows Query Failed"
        />

        <DataTable
          ariaLabel="Quarantined interval rows"
          data={quarantineRows}
          columns={columns}
          getRowId={(row) =>
            `${row.meterSerial}-${row.reasonCode}-${row.intervalStartUtc ?? 'na'}-${row.obisCode ?? 'na'}-${row.rawValue ?? 'na'}-${row.rawByteOffset ?? 'na'}`
          }
          isLoading={isLoading}
          manualPagination
          pagination={pagination}
          onPaginationChange={onPaginationChange}
          totalRowCount={totalCount}
          filterResetKey={`${orgUnitId}|${selectedBatchId}|${reasonFilter}`}
          hasActiveFilters={reasonFilter !== ALL_QUARANTINE_REASONS}
          onClearFilters={() => onReasonFilterChange(ALL_QUARANTINE_REASONS)}
          filterSlot={
            <Select value={reasonFilter} onValueChange={onReasonFilterChange}>
              <SelectTrigger aria-label="Filter quarantine reason" className="h-9 w-64">
                <SelectValue placeholder="All Reason Codes" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ALL_QUARANTINE_REASONS}>All Reason Codes</SelectItem>
                {Object.values(QuarantineReasonCode).map((code) => (
                  <SelectItem key={code} value={code}>
                    {code}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          }
          emptyIcon={<AlertTriangle aria-hidden="true" className="h-6 w-6" />}
          emptyTitle="Zero quarantined rows in this batch"
        />
      </CardContent>
    </Card>
  );
}
