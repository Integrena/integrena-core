import {
  Button,
  CopyableIdPill,
  DataTable,
  formatUtcTimestamp,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { RefreshCw, Search, Zap } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import { useDebouncedValue, useOperatorSession, useOutages } from '../../application';
import { type OutageItem, OutageStatus, type OutageStatusValue } from '../../domain';
import { ApiProblemBanner, mapOpsStatusTone } from '../shared';

export interface OutagesPageProps {
  readonly initialFeederId?: string;
  readonly onTraceMeter: (meterSerial: string) => void;
}

const ALL_STATUS = '__ALL__';

export function OutagesPage({
  initialFeederId = '',
  onTraceMeter,
}: OutagesPageProps): React.JSX.Element {
  const { orgUnitId } = useOperatorSession();
  const [statusFilter, setStatusFilter] = useState<string>(ALL_STATUS);
  const [feederSearch, setFeederSearch] = useState<string>(initialFeederId);
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });

  useEffect(() => {
    setFeederSearch(initialFeederId);
  }, [initialFeederId]);

  const debouncedFeeder = useDebouncedValue(feederSearch.trim(), 300);

  const outagesQuery = useOutages({
    status: statusFilter === ALL_STATUS ? undefined : (statusFilter as OutageStatusValue),
    feederId: debouncedFeeder || undefined,
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
  });

  const columns = useMemo<readonly ColumnDef<OutageItem, unknown>[]>(
    () => [
      {
        accessorKey: 'id',
        header: 'Outage ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={18} />,
      },
      {
        accessorKey: 'meterSerial',
        header: 'Meter Serial',
        cell: ({ row }) => <CopyableIdPill value={row.original.meterSerial} />,
      },
      {
        accessorKey: 'severity',
        header: 'Severity',
        cell: ({ row }) => (
          <StatusBadge
            label={row.original.severity}
            tone={mapOpsStatusTone(row.original.severity)}
          />
        ),
      },
      {
        accessorKey: 'status',
        header: 'Status',
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        id: 'topology',
        header: 'Feeder / Transformer',
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground">
            {row.original.feederId ?? '—'} / {row.original.transformerId ?? '—'}
          </span>
        ),
      },
      {
        accessorKey: 'escalationGroupWorkflowId',
        header: 'Escalation Group',
        cell: ({ row }) =>
          row.original.escalationGroupWorkflowId ? (
            <CopyableIdPill value={row.original.escalationGroupWorkflowId} truncateLength={16} />
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          ),
      },
      {
        accessorKey: 'detectedAtUtc',
        header: 'Detected / Restored (UTC)',
        cell: ({ row }) => (
          <div className="space-y-0.5 font-mono text-xs tabular-nums text-muted-foreground">
            <div>{formatUtcTimestamp(row.original.detectedAtUtc)}</div>
            {row.original.restoredAtUtc ? (
              <div className="text-[11px] text-status-healthy-fg">
                Restored {formatUtcTimestamp(row.original.restoredAtUtc)}
              </div>
            ) : null}
          </div>
        ),
      },
      {
        id: 'trace',
        header: '',
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            onClick={() => onTraceMeter(row.original.meterSerial)}
            className="h-7 gap-1 text-xs"
          >
            <Search aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Trace</span>
          </Button>
        ),
      },
    ],
    [onTraceMeter],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title="Storm Outages & Feeder Escalations"
        description="Real-time AMI last-gasp outage detections (auto-refreshing every 15s), transformer/feeder aggregation groups, and restoration status."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={outagesQuery.isFetching}
            onClick={() => void outagesQuery.refetch()}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${outagesQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={outagesQuery.problem}
        onRetry={() => void outagesQuery.refetch()}
        titlePrefix="Storm Outages Query Failed"
      />

      <DataTable
        ariaLabel="Storm outages"
        data={outagesQuery.data?.items ?? []}
        columns={columns}
        getRowId={(row) => row.id}
        isLoading={outagesQuery.isLoading}
        manualPagination
        pagination={pagination}
        onPaginationChange={setPagination}
        totalRowCount={outagesQuery.data?.totalCount ?? 0}
        filterResetKey={`${orgUnitId}|${statusFilter}|${debouncedFeeder}`}
        searchValue={feederSearch}
        onSearchChange={setFeederSearch}
        searchPlaceholder="Filter by Feeder ID (e.g. FDR-7)..."
        searchAriaLabel="Filter by Feeder ID"
        hasActiveFilters={statusFilter !== ALL_STATUS || feederSearch.trim().length > 0}
        onClearFilters={() => {
          setStatusFilter(ALL_STATUS);
          setFeederSearch('');
        }}
        filterSlot={
          <Select value={statusFilter} onValueChange={setStatusFilter}>
            <SelectTrigger aria-label="Filter outage status" className="h-9 w-44">
              <SelectValue placeholder="All Statuses" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL_STATUS}>All Statuses</SelectItem>
              {Object.values(OutageStatus).map((status) => (
                <SelectItem key={status} value={status}>
                  {status}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        }
        emptyIcon={<Zap aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No active or historical storm outages"
        emptyDescription="Grid last-gasp events and feeder escalations will surface here in real time."
      />
    </div>
  );
}
