import {
  Button,
  CopyableIdPill,
  DataTable,
  formatUtcTimestamp,
  Input,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { ArrowUpRight, Layers, RefreshCw } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useDebouncedValue, useExtractions, useOperatorSession } from '../../application';
import {
  type ExtractionJob,
  ExtractionJobStatus,
  type ExtractionJobStatusValue,
} from '../../domain';
import { ApiProblemBanner, formatInteger, mapOpsStatusTone } from '../shared';

export interface ExtractionsPageProps {
  readonly onOpenJob: (jobId: string) => void;
}

const ALL_STATUS = '__ALL__';

export function ExtractionsPage({ onOpenJob }: ExtractionsPageProps): React.JSX.Element {
  const { orgUnitId } = useOperatorSession();
  const [statusFilter, setStatusFilter] = useState<string>(ALL_STATUS);
  const [requestedBySearch, setRequestedBySearch] = useState<string>('');
  const [hesVendorFilter, setHesVendorFilter] = useState<string>('');
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });

  const debouncedRequestedBy = useDebouncedValue(requestedBySearch.trim(), 300);
  const debouncedHesVendor = useDebouncedValue(hesVendorFilter.trim(), 300);

  const extractionsQuery = useExtractions({
    status: statusFilter === ALL_STATUS ? undefined : (statusFilter as ExtractionJobStatusValue),
    requestedBySystem: debouncedRequestedBy || undefined,
    hesVendor: debouncedHesVendor || undefined,
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
  });

  const columns = useMemo<readonly ColumnDef<ExtractionJob, unknown>[]>(
    () => [
      {
        accessorKey: 'id',
        header: 'Job ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={20} />,
      },
      {
        accessorKey: 'status',
        header: 'Status',
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        accessorKey: 'requestedBySystem',
        header: 'Requested By',
        cell: ({ row }) => (
          <span className="font-mono text-xs font-medium">{row.original.requestedBySystem}</span>
        ),
      },
      {
        accessorKey: 'deliveryMode',
        header: 'Mode',
        cell: ({ row }) => (
          <span className="rounded border border-border bg-muted px-2 py-0.5 font-mono text-xs">
            {row.original.deliveryMode}
          </span>
        ),
      },
      {
        id: 'slices',
        header: 'Slices (Done / Failed / Total)',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums">
            {formatInteger(row.original.completedSlices)} /{' '}
            <span
              className={
                row.original.failedSlices > 0 ? 'font-semibold text-status-critical-fg' : ''
              }
            >
              {formatInteger(row.original.failedSlices)}
            </span>{' '}
            / {formatInteger(row.original.totalSlices)}
          </span>
        ),
      },
      {
        accessorKey: 'correlationId',
        header: 'Correlation ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.correlationId} truncateLength={20} />,
      },
      {
        accessorKey: 'createdAtUtc',
        header: 'Created (UTC)',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums text-muted-foreground">
            {formatUtcTimestamp(row.original.createdAtUtc)}
          </span>
        ),
      },
      {
        id: 'actions',
        header: '',
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            onClick={() => onOpenJob(row.original.id)}
            className="h-7 gap-1 text-xs"
          >
            <span>Inspect</span>
            <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        ),
      },
    ],
    [onOpenJob],
  );

  const items = extractionsQuery.data?.items ?? [];
  const totalCount = extractionsQuery.data?.totalCount ?? 0;

  return (
    <div className="space-y-6">
      <PageHeader
        title="HES Extraction Jobs"
        description="Orchestrated Temporal fan-out jobs across utility HES endpoints with live slice completion tracking."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={extractionsQuery.isFetching}
            onClick={() => void extractionsQuery.refetch()}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${extractionsQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={extractionsQuery.problem}
        onRetry={() => void extractionsQuery.refetch()}
        titlePrefix="Extraction Jobs Query Failed"
      />

      <DataTable
        ariaLabel="HES extraction jobs"
        data={items}
        columns={columns}
        getRowId={(row) => row.id}
        isLoading={extractionsQuery.isLoading}
        manualPagination
        pagination={pagination}
        onPaginationChange={setPagination}
        totalRowCount={totalCount}
        filterResetKey={`${orgUnitId}|${statusFilter}|${debouncedRequestedBy}|${debouncedHesVendor}`}
        onRowClick={(row) => onOpenJob(row.id)}
        searchValue={requestedBySearch}
        onSearchChange={setRequestedBySearch}
        searchPlaceholder="Filter by requesting system (e.g. oracle_mdm)..."
        searchAriaLabel="Filter by requesting system"
        hasActiveFilters={
          statusFilter !== ALL_STATUS ||
          requestedBySearch.trim().length > 0 ||
          hesVendorFilter.trim().length > 0
        }
        onClearFilters={() => {
          setStatusFilter(ALL_STATUS);
          setRequestedBySearch('');
          setHesVendorFilter('');
        }}
        filterSlot={
          <div className="flex flex-wrap items-center gap-2">
            <Select value={statusFilter} onValueChange={setStatusFilter}>
              <SelectTrigger aria-label="Filter extraction status" className="h-9 w-44">
                <SelectValue placeholder="All Statuses" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ALL_STATUS}>All Statuses</SelectItem>
                {Object.values(ExtractionJobStatus).map((status) => (
                  <SelectItem key={status} value={status}>
                    {status}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            <Input
              aria-label="Filter by HES vendor"
              className="h-9 w-40 text-xs"
              placeholder="HES vendor..."
              value={hesVendorFilter}
              onChange={(event) => setHesVendorFilter(event.target.value)}
            />
          </div>
        }
        emptyIcon={<Layers aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No extraction jobs recorded"
        emptyDescription="Dispatched HES interval extraction jobs will appear here automatically."
      />
    </div>
  );
}
