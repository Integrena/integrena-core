import {
  Button,
  CopyableIdPill,
  DataTable,
  formatLocalTimestamp,
  formatUtcTimestamp,
  Input,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import {
  AlertTriangle,
  FileCode2,
  Package,
  RefreshCw,
  RotateCcw,
  TableProperties,
} from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useBatches, useDebouncedValue, useOperatorSession } from '../../application';
import {
  type BatchManifest,
  BatchStatus,
  type BatchStatusValue,
  canOperateCockpit,
  KnownDataEntityKey,
  ReplayStage,
  ReplayTargetType,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatInteger,
  mapOpsStatusTone,
  RawSnippetSheet,
  type RawSnippetTarget,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';

export interface BatchesPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

const BATCH_STATUS_OPTIONS: readonly BatchStatusValue[] = [
  BatchStatus.RECEIVED,
  BatchStatus.PROCESSING,
  BatchStatus.NORMALIZED,
  BatchStatus.DELIVERED,
  BatchStatus.FAILED,
];

const DEFAULT_BATCH_PAGE_SIZE = 50;

export function BatchesPage({ onNavigate }: BatchesPageProps): React.JSX.Element {
  const { capabilities, orgUnitId } = useOperatorSession();
  const canReplay = canOperateCockpit(capabilities);

  const [statusFilter, setStatusFilter] = useState<string>('ALL');
  const [hesVendorInput, setHesVendorInput] = useState<string>('');
  const [correlationInput, setCorrelationInput] = useState<string>('');
  const [pagination, setPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize: DEFAULT_BATCH_PAGE_SIZE,
  });
  const [snippetTarget, setSnippetTarget] = useState<RawSnippetTarget | null>(null);
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  const debouncedVendor = useDebouncedValue(hesVendorInput.trim(), 250);
  const debouncedCorrelation = useDebouncedValue(correlationInput.trim(), 250);

  const matchedStatus = BATCH_STATUS_OPTIONS.find((s) => s === statusFilter);
  const batchesQuery = useBatches({
    status: matchedStatus,
    hesVendor: debouncedVendor || undefined,
    correlationId: debouncedCorrelation || undefined,
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
  });

  const batches = batchesQuery.data?.items ?? [];

  const columns = useMemo<ColumnDef<BatchManifest>[]>(
    () => [
      {
        accessorKey: 'id',
        header: 'Batch ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.id} />,
      },
      {
        accessorKey: 'hesVendor',
        header: 'HES Source',
        cell: ({ row }) => (
          <div>
            <div className="font-medium text-foreground">{row.original.hesVendor}</div>
            <div className="font-mono text-xs text-muted-foreground">
              {row.original.hesEndpointKey}
            </div>
          </div>
        ),
      },
      {
        accessorKey: 'status',
        header: 'Status',
        cell: ({ row }) => (
          <div className="flex items-center gap-1.5">
            <StatusBadge
              label={row.original.status}
              tone={mapOpsStatusTone(row.original.status)}
            />
            {row.original.isZeroLossBalanced ? (
              <StatusBadge label="ZERO-LOSS OK" tone={StatusTone.HEALTHY} />
            ) : (
              <StatusBadge label="UNBALANCED" tone={StatusTone.CRITICAL} />
            )}
          </div>
        ),
      },
      {
        id: 'accounting',
        header: 'Zero-Loss Accounting',
        cell: ({ row }) => {
          const b = row.original;
          return (
            <div className="font-mono text-xs tabular-nums">
              <span className="text-foreground">{formatInteger(b.rawRowCount)} raw</span>
              <span className="text-muted-foreground"> = </span>
              <span className="text-status-healthy-fg">{formatInteger(b.validRowCount)} valid</span>
              <span className="text-muted-foreground"> + </span>
              <span className="text-status-warning-fg">
                {formatInteger(b.quarantinedRowCount)} quar
              </span>
              <span className="text-muted-foreground"> + </span>
              <span className="text-muted-foreground">
                {formatInteger(b.duplicateRowCount)} dup
              </span>
            </div>
          );
        },
      },
      {
        accessorKey: 'receivedAtUtc',
        header: 'Received',
        cell: ({ row }) => (
          <span
            title={formatUtcTimestamp(row.original.receivedAtUtc)}
            className="font-mono text-xs tabular-nums text-foreground"
          >
            {formatLocalTimestamp(row.original.receivedAtUtc)}
          </span>
        ),
      },
      {
        id: 'actions',
        header: 'Actions',
        cell: ({ row }) => {
          const b = row.original;
          return (
            <div className="flex flex-wrap items-center gap-1.5">
              <Button
                type="button"
                size="sm"
                variant="outline"
                className="h-7 gap-1 px-2 text-xs"
                onClick={() =>
                  setSnippetTarget({
                    batchId: b.id,
                    label: `Batch ${b.id}`,
                  })
                }
              >
                <FileCode2 aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Raw</span>
              </Button>
              {b.quarantinedRowCount > 0 ? (
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  className="h-7 gap-1 px-2 text-xs"
                  onClick={() => onNavigate({ to: '/quarantine', batchId: b.id })}
                >
                  <AlertTriangle aria-hidden="true" className="h-3.5 w-3.5" />
                  <span>Quarantine</span>
                </Button>
              ) : null}
              {b.silverUri ? (
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  className="h-7 gap-1 px-2 text-xs"
                  onClick={() =>
                    onNavigate({
                      to: '/explorer',
                      entityKey: KnownDataEntityKey.INTERVAL_READINGS,
                      batchId: b.id,
                    })
                  }
                >
                  <TableProperties aria-hidden="true" className="h-3.5 w-3.5" />
                  <span>Normalized</span>
                </Button>
              ) : null}
              <Button
                type="button"
                size="sm"
                variant="secondary"
                disabled={!canReplay}
                title={
                  !canReplay
                    ? 'Requires Operations Operator capability to trigger batch replay'
                    : undefined
                }
                className="h-7 gap-1 px-2 text-xs"
                onClick={() =>
                  setReplaySeed({
                    targetId: b.id,
                    targetType: ReplayTargetType.BATCH,
                    targetStage:
                      b.quarantinedRowCount > 0
                        ? ReplayStage.STAGE_2_QUARANTINE
                        : ReplayStage.STAGE_1_BRONZE_RAW,
                    correlationId: b.correlationId,
                  })
                }
              >
                <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Replay</span>
              </Button>
            </div>
          );
        },
      },
    ],
    [canReplay, onNavigate],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title="AMI Batches"
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={batchesQuery.isFetching}
            onClick={() => void batchesQuery.refetch()}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${batchesQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner problem={batchesQuery.problem} onRetry={() => void batchesQuery.refetch()} />

      <DataTable
        variant="grid"
        columns={columns}
        data={batches}
        getRowId={(b) => b.id}
        ariaLabel="AMI Batches table"
        manualPagination
        pagination={pagination}
        onPaginationChange={setPagination}
        totalRowCount={batchesQuery.data?.totalCount ?? 0}
        filterResetKey={`${orgUnitId}|${statusFilter}|${debouncedVendor}|${debouncedCorrelation}`}
        searchValue={correlationInput}
        onSearchChange={setCorrelationInput}
        searchPlaceholder="Filter by correlation ID..."
        searchAriaLabel="Filter by correlation ID"
        hasActiveFilters={
          statusFilter !== 'ALL' ||
          hesVendorInput.trim().length > 0 ||
          correlationInput.trim().length > 0
        }
        onClearFilters={() => {
          setStatusFilter('ALL');
          setHesVendorInput('');
          setCorrelationInput('');
        }}
        filterSlot={
          <div className="flex flex-wrap items-center gap-2">
            <Select value={statusFilter} onValueChange={setStatusFilter}>
              <SelectTrigger aria-label="Filter by batch status" className="h-9 w-40 text-xs">
                <SelectValue placeholder="All Statuses" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="ALL">All Statuses</SelectItem>
                {BATCH_STATUS_OPTIONS.map((st) => (
                  <SelectItem key={st} value={st}>
                    {st}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            <Input
              aria-label="Filter by HES vendor"
              className="h-9 w-44 text-xs"
              placeholder="HES vendor..."
              value={hesVendorInput}
              onChange={(event) => setHesVendorInput(event.target.value)}
            />
          </div>
        }
        emptyIcon={<Package aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No AMI batches"
        isLoading={batchesQuery.isLoading}
      />

      <RawSnippetSheet target={snippetTarget} onClose={() => setSnippetTarget(null)} />
      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}
