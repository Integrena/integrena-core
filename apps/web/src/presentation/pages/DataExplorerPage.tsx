import {
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  CopyableIdPill,
  DataTable,
  formatUtcTimestamp,
  Input,
  PageHeader,
  StatusBadge,
  Tabs,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import {
  ArrowRight,
  Database,
  RefreshCw,
  Search,
} from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import { useDebouncedValue, useOperatorSession, useRecords } from '../../application';
import {
  ExplorerEntityType,
  type ExplorerEntityTypeValue,
  type ExplorerRecordSummary,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatInteger,
  mapOpsStatusTone,
} from '../shared';

export interface DataExplorerPageProps {
  readonly initialEntityType?: ExplorerEntityTypeValue;
  readonly initialQuery?: string;
  readonly initialBatchId?: string;
  readonly onNavigate: CockpitNavigateFn;
}

const ENTITY_TABS: readonly {
  readonly value: ExplorerEntityTypeValue;
  readonly label: string;
}[] = [
  { value: ExplorerEntityType.METER_ASSET, label: 'Meters' },
  { value: ExplorerEntityType.SERVICE_ORDER, label: 'Service Orders' },
  { value: ExplorerEntityType.WORK_ORDER, label: 'Work Orders' },
  { value: ExplorerEntityType.SILVER_INTERVAL, label: 'Clean Intervals' },
];

const DEFAULT_PAGE_SIZE = 50;

export function DataExplorerPage({
  initialEntityType = ExplorerEntityType.METER_ASSET,
  initialQuery = '',
  initialBatchId = '',
  onNavigate,
}: DataExplorerPageProps): React.JSX.Element {
  const { orgUnitId } = useOperatorSession();
  const [entityType, setEntityType] = useState<ExplorerEntityTypeValue>(initialEntityType);
  const [searchInput, setSearchInput] = useState<string>(initialQuery);
  const [batchIdFilter, setBatchIdFilter] = useState<string>(initialBatchId);
  const [pagination, setPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize: DEFAULT_PAGE_SIZE,
  });

  useEffect(() => {
    setEntityType(initialEntityType);
    setSearchInput(initialQuery);
    setBatchIdFilter(initialBatchId);
    setPagination((prev) => (prev.pageIndex === 0 ? prev : { ...prev, pageIndex: 0 }));
  }, [initialEntityType, initialQuery, initialBatchId]);

  const debouncedQuery = useDebouncedValue(searchInput.trim(), 250);
  const debouncedBatchId = useDebouncedValue(batchIdFilter.trim(), 250);

  const recordsQuery = useRecords({
    entityType,
    query: debouncedQuery || undefined,
    batchId:
      entityType === ExplorerEntityType.SILVER_INTERVAL ? debouncedBatchId || undefined : undefined,
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
  });

  const rows = recordsQuery.data?.items ?? [];

  const columns = useMemo<ColumnDef<ExplorerRecordSummary>[]>(
    () => [
      {
        accessorKey: 'primaryKey',
        header: 'Primary Key',
        cell: ({ row }) => (
          <div>
            <div className="font-mono text-sm font-semibold text-foreground">
              {row.original.primaryKey}
            </div>
            <CopyableIdPill value={row.original.recordId} />
          </div>
        ),
      },
      {
        accessorKey: 'status',
        header: 'Status',
        cell: ({ row }) => (
          <StatusBadge
            label={row.original.status}
            tone={mapOpsStatusTone(row.original.status)}
          />
        ),
      },
      {
        accessorKey: 'sourceSystem',
        header: 'Source',
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground">
            {row.original.sourceSystem ?? '—'}
          </span>
        ),
      },
      {
        accessorKey: 'summary',
        header: 'Details',
        cell: ({ row }) => (
          <span className="text-xs text-foreground">{row.original.summary}</span>
        ),
      },
      {
        accessorKey: 'updatedAtUtc',
        header: 'Updated (UTC)',
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground">
            {row.original.updatedAtUtc ? formatUtcTimestamp(row.original.updatedAtUtc) : '—'}
          </span>
        ),
      },
      {
        id: 'inspect',
        header: 'Pipeline',
        cell: ({ row }) => (
          <Button
            type="button"
            size="sm"
            variant="outline"
            className="h-7 gap-1 px-2.5 text-xs"
            onClick={() =>
              onNavigate({
                to: '/explorer/$entityType/$recordId',
                entityType: row.original.entityType,
                recordId: row.original.recordId,
              })
            }
          >
            <span>Inspect Pipeline</span>
            <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        ),
      },
    ],
    [onNavigate],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title="Data Explorer"
        description="Browse individual meters, service orders, work orders, and clean Silver interval readings — click any record to view its complete 4-stage pipeline and replay any stage."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void recordsQuery.refetch()}
            className="gap-1.5"
          >
            <RefreshCw aria-hidden="true" className="h-4 w-4" />
            <span>Refresh</span>
          </Button>
        }
      />

      <Tabs
        value={entityType}
        onValueChange={(next) => {
          const matched = ENTITY_TABS.find((t) => t.value === next);
          if (matched) {
            setEntityType(matched.value);
          }
        }}
      >
        <TabsList>
          {ENTITY_TABS.map((tab) => (
            <TabsTrigger key={tab.value} value={tab.value}>
              {tab.label}
            </TabsTrigger>
          ))}
        </TabsList>
      </Tabs>

      <ApiProblemBanner problem={recordsQuery.problem} titlePrefix="Unable to load records" />

      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="flex items-center justify-between text-base">
            <span className="flex items-center gap-2">
              <Database aria-hidden="true" className="h-4 w-4 text-primary" />
              <span>
                {ENTITY_TABS.find((t) => t.value === entityType)?.label ?? 'Records'} (
                {formatInteger(recordsQuery.data?.totalCount ?? 0)})
              </span>
            </span>
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-4">
          <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
            <div className="relative">
              <Search
                aria-hidden="true"
                className="pointer-events-none absolute top-1/2 left-3 h-4 w-4 -translate-y-1/2 text-muted-foreground"
              />
              <Input
                aria-label="Search records"
                className="pl-9 font-mono text-sm"
                placeholder="Search by Meter Serial, Order ID, Service Point, or Record ID..."
                value={searchInput}
                onChange={(event) => setSearchInput(event.target.value)}
              />
            </div>
            {entityType === ExplorerEntityType.SILVER_INTERVAL ? (
              <Input
                aria-label="Filter by Batch ID"
                className="font-mono text-sm"
                placeholder="Optional Batch ID filter (e.g. ig_bat_...)..."
                value={batchIdFilter}
                onChange={(event) => setBatchIdFilter(event.target.value)}
              />
            ) : null}
          </div>

          <DataTable
            columns={columns}
            data={rows}
            getRowId={(r) => r.recordId}
            ariaLabel="Data Explorer records table"
            manualPagination
            pagination={pagination}
            onPaginationChange={setPagination}
            totalRowCount={recordsQuery.data?.totalCount ?? 0}
            filterResetKey={`${orgUnitId}|${entityType}|${debouncedQuery}|${debouncedBatchId}`}
            emptyTitle="No matching records found"
            emptyDescription="Try another search term or switch entity tabs."
            isLoading={recordsQuery.isLoading}
          />
        </CardContent>
      </Card>
    </div>
  );
}
