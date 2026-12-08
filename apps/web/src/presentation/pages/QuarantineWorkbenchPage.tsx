import {
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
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
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { AlertTriangle, Download, FileCode2, RefreshCw, RotateCcw } from 'lucide-react';
import React, { useEffect, useMemo, useRef, useState } from 'react';
import {
  useBatches,
  useBatchQuarantine,
  useOperatorSession,
  useReprocessQuarantine,
} from '../../application';
import {
  type BatchManifest,
  canOperateCockpit,
  QuarantineReasonCode,
  type QuarantineRow,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  clampRawSnippetLength,
  formatBytesCompact,
  formatInteger,
  mapOpsStatusTone,
  RawSnippetSheet,
  type RawSnippetTarget,
} from '../shared';

export interface QuarantineWorkbenchPageProps {
  readonly initialBatchId?: string;
}

const ALL_REASONS = '__ALL__';

function escapeCsvCell(raw: string | number | null | undefined): string {
  if (raw === null || raw === undefined) {
    return '""';
  }
  const str = String(raw);
  // Mitigate spreadsheet formula injection (OWASP CSV injection)
  const safe = /^[=+\-@\t\r]/.test(str) ? `'${str}` : str;
  return `"${safe.replaceAll('"', '""')}"`;
}

export function buildQuarantineCsv(rows: readonly QuarantineRow[]): string {
  const header = [
    'meter_serial',
    'reason_code',
    'remediation_hint',
    'interval_start_utc',
    'obis_code',
    'raw_value',
    'detail',
    'raw_byte_offset',
    'raw_byte_length',
  ];
  const lines = [
    header.join(','),
    ...rows.map((row) =>
      [
        escapeCsvCell(row.meterSerial),
        escapeCsvCell(row.reasonCode),
        escapeCsvCell(row.remediationHint),
        escapeCsvCell(row.intervalStartUtc),
        escapeCsvCell(row.obisCode),
        escapeCsvCell(row.rawValue),
        escapeCsvCell(row.detail),
        escapeCsvCell(row.rawByteOffset),
        escapeCsvCell(row.rawByteLength),
      ].join(','),
    ),
  ];
  return lines.join('\n');
}

export function QuarantineWorkbenchPage({
  initialBatchId = '',
}: QuarantineWorkbenchPageProps): React.JSX.Element {
  const { capabilities, orgUnitId } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);

  const [selectedBatchId, setSelectedBatchId] = useState<string>(initialBatchId);
  const [reasonFilter, setReasonFilter] = useState<string>(ALL_REASONS);
  const [batchPagination, setBatchPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize: 20,
  });
  const [quarantinePagination, setQuarantinePagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize: 50,
  });
  const [snippetTarget, setSnippetTarget] = useState<RawSnippetTarget | null>(null);
  const [reprocessOpen, setReprocessOpen] = useState(false);

  const prevOrgUnitRef = useRef<string>(orgUnitId);

  // Sync deep-linked batch ID; on OU switch clear selectedBatchId to '' (never reuse stale OU batch)
  useEffect(() => {
    if (prevOrgUnitRef.current !== orgUnitId) {
      prevOrgUnitRef.current = orgUnitId;
      setSelectedBatchId('');
    } else {
      setSelectedBatchId(initialBatchId);
    }
    setBatchPagination((prev) => (prev.pageIndex === 0 ? prev : { ...prev, pageIndex: 0 }));
    setQuarantinePagination((prev) => (prev.pageIndex === 0 ? prev : { ...prev, pageIndex: 0 }));
  }, [initialBatchId, orgUnitId]);

  const batchesQuery = useBatches({
    limit: batchPagination.pageSize,
    offset: batchPagination.pageIndex * batchPagination.pageSize,
  });
  const batches = batchesQuery.data?.items ?? [];

  useEffect(() => {
    if (!selectedBatchId && !batchesQuery.isFetching && batches.length > 0) {
      const quarantinedFirst = batches.find((b) => b.quarantinedRowCount > 0) ?? batches[0];
      if (quarantinedFirst) {
        setSelectedBatchId(quarantinedFirst.id);
      }
    }
  }, [batches, batchesQuery.isFetching, selectedBatchId]);

  const selectedBatch = batches.find((b) => b.id === selectedBatchId) ?? null;

  const quarantineQuery = useBatchQuarantine(
    selectedBatchId
      ? {
          batchId: selectedBatchId,
          reasonCode: reasonFilter === ALL_REASONS ? undefined : reasonFilter,
          limit: quarantinePagination.pageSize,
          offset: quarantinePagination.pageIndex * quarantinePagination.pageSize,
        }
      : null,
  );

  const reprocessMutation = useReprocessQuarantine();

  const handleExportCsv = () => {
    const rows = quarantineQuery.data?.rows ?? [];
    if (rows.length === 0 || !selectedBatchId) {
      return;
    }
    const csv = buildQuarantineCsv(rows);
    const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = url;
    anchor.download = `quarantine-${selectedBatchId}.csv`;
    anchor.click();
    globalThis.setTimeout(() => URL.revokeObjectURL(url), 1_000);
  };

  const batchColumns = useMemo<readonly ColumnDef<BatchManifest, unknown>[]>(
    () => [
      {
        accessorKey: 'id',
        header: 'Batch ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={18} />,
      },
      {
        accessorKey: 'hesVendor',
        header: 'HES Vendor',
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.hesVendor}</span>,
      },
      {
        accessorKey: 'status',
        header: 'Status',
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        id: 'counts',
        header: 'Raw / Valid / Quarantined',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums">
            {formatInteger(row.original.rawRowCount)} / {formatInteger(row.original.validRowCount)}{' '}
            /{' '}
            <strong
              className={
                row.original.quarantinedRowCount > 0 ? 'text-status-warning-fg' : 'text-foreground'
              }
            >
              {formatInteger(row.original.quarantinedRowCount)}
            </strong>
          </span>
        ),
      },
      {
        accessorKey: 'isZeroLossBalanced',
        header: 'Zero-Loss',
        cell: ({ row }) => (
          <StatusBadge
            label={row.original.isZeroLossBalanced ? 'BALANCED' : 'UNBALANCED'}
            tone={row.original.isZeroLossBalanced ? StatusTone.HEALTHY : StatusTone.CRITICAL}
          />
        ),
      },
      {
        accessorKey: 'bronzeBytes',
        header: 'Size',
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground">
            {formatBytesCompact(row.original.bronzeBytes)}
          </span>
        ),
      },
      {
        id: 'inspect',
        header: '',
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            onClick={() =>
              setSnippetTarget({
                batchId: row.original.id,
                totalBytes: row.original.bronzeBytes,
                label: `Bronze file snippet for ${row.original.id}`,
              })
            }
            className="h-7 gap-1 text-xs"
          >
            <FileCode2 aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Bronze</span>
          </Button>
        ),
      },
    ],
    [],
  );

  const quarantineColumns = useMemo<readonly ColumnDef<QuarantineRow, unknown>[]>(
    () => [
      {
        accessorKey: 'meterSerial',
        header: 'Meter Serial',
        cell: ({ row }) => <CopyableIdPill value={row.original.meterSerial} />,
      },
      {
        accessorKey: 'reasonCode',
        header: 'Reason Code',
        cell: ({ row }) => (
          <StatusBadge label={row.original.reasonCode} tone={StatusTone.WARNING} />
        ),
      },
      {
        accessorKey: 'remediationHint',
        header: 'Remediation Hint',
        cell: ({ row }) => (
          <p className="max-w-md text-xs text-foreground">{row.original.remediationHint}</p>
        ),
      },
      {
        accessorKey: 'obisCode',
        header: 'OBIS / Raw Value',
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground">
            {row.original.obisCode ?? '—'} · {row.original.rawValue ?? '—'}
          </span>
        ),
      },
      {
        accessorKey: 'intervalStartUtc',
        header: 'Interval (UTC)',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums text-muted-foreground">
            {row.original.intervalStartUtc
              ? formatUtcTimestamp(row.original.intervalStartUtc)
              : '—'}
          </span>
        ),
      },
      {
        id: 'rawSnippet',
        header: 'Bronze Slice',
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={!selectedBatchId}
            onClick={() =>
              setSnippetTarget({
                batchId: selectedBatchId,
                offset: Math.max(0, row.original.rawByteOffset ?? 0),
                length: clampRawSnippetLength(row.original.rawByteLength ?? 2048),
                totalBytes: selectedBatch?.bronzeBytes,
                label: `Quarantined meter ${row.original.meterSerial} (offset ${row.original.rawByteOffset ?? 0})`,
              })
            }
            className="h-7 gap-1.5 text-xs"
          >
            <FileCode2 aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Inspect Raw</span>
          </Button>
        ),
      },
    ],
    [selectedBatch?.bronzeBytes, selectedBatchId],
  );

  const reprocessProblem =
    reprocessMutation.data && !reprocessMutation.data.ok ? reprocessMutation.data.error : null;
  const isRefreshing = batchesQuery.isFetching || quarantineQuery.isFetching;
  const quarantineRows = quarantineQuery.data?.rows ?? [];

  return (
    <div className="space-y-6">
      <PageHeader
        title="Quarantine & Pre-VEE Workbench"
        description="Inspect Bronze AMI batches, pinpoint exact byte offsets for quarantined intervals, export CSV reports, and trigger audited Stage 2 reprocessing."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={isRefreshing}
            onClick={() => {
              void batchesQuery.refetch();
              if (selectedBatchId) {
                void quarantineQuery.refetch();
              }
            }}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${isRefreshing ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={batchesQuery.problem}
        onRetry={() => void batchesQuery.refetch()}
        titlePrefix="AMI Batches Query Failed"
      />

      <DataTable
        ariaLabel="AMI batch manifests"
        data={batches}
        columns={batchColumns}
        getRowId={(row) => row.id}
        isLoading={batchesQuery.isLoading}
        manualPagination
        pagination={batchPagination}
        onPaginationChange={setBatchPagination}
        totalRowCount={batchesQuery.data?.totalCount ?? 0}
        maxHeight="300px"
        onRowClick={(batch) => setSelectedBatchId(batch.id)}
        getRowClassName={(batch) => (batch.id === selectedBatchId ? 'bg-muted/70' : undefined)}
        emptyIcon={<AlertTriangle aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No AMI batches ingested yet"
      />

      {selectedBatchId ? (
        <Card>
          <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-3 pb-3">
            <div className="space-y-1">
              <CardTitle className="flex flex-wrap items-center gap-2 text-base">
                <span>Quarantined Rows for</span>
                <CopyableIdPill value={selectedBatchId} />
              </CardTitle>
              {selectedBatch ? (
                <p className="text-xs text-muted-foreground">
                  {formatInteger(selectedBatch.quarantinedRowCount)} quarantined rows · Bronze
                  SHA-256{' '}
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
                onClick={handleExportCsv}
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
                  quarantineQuery.isError ||
                  quarantineQuery.data?.totalCount === 0 ||
                  (selectedBatch !== null && !selectedBatch.quarantineUri)
                }
                title={
                  !canOperate
                    ? 'Requires ops:operator capability'
                    : selectedBatch !== null && !selectedBatch.quarantineUri
                      ? 'Batch has no quarantine artifact'
                      : 'Reprocess quarantined rows after fixing reference data'
                }
                onClick={() => {
                  reprocessMutation.reset();
                  setReprocessOpen(true);
                }}
                className="gap-1.5"
              >
                <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Reprocess Quarantine</span>
              </Button>
            </div>
          </CardHeader>
          <CardContent className="space-y-4">
            <ApiProblemBanner
              problem={quarantineQuery.problem}
              onRetry={() => void quarantineQuery.refetch()}
              titlePrefix="Quarantine Rows Query Failed"
            />

            <DataTable
              ariaLabel="Quarantined interval rows"
              data={quarantineRows}
              columns={quarantineColumns}
              getRowId={(row) =>
                `${row.meterSerial}-${row.reasonCode}-${row.intervalStartUtc ?? 'na'}-${row.obisCode ?? 'na'}-${row.rawValue ?? 'na'}-${row.rawByteOffset ?? 'na'}`
              }
              isLoading={quarantineQuery.isLoading}
              manualPagination
              pagination={quarantinePagination}
              onPaginationChange={setQuarantinePagination}
              totalRowCount={quarantineQuery.data?.totalCount ?? 0}
              filterResetKey={`${orgUnitId}|${selectedBatchId}|${reasonFilter}`}
              hasActiveFilters={reasonFilter !== ALL_REASONS}
              onClearFilters={() => setReasonFilter(ALL_REASONS)}
              filterSlot={
                <Select value={reasonFilter} onValueChange={setReasonFilter}>
                  <SelectTrigger aria-label="Filter quarantine reason" className="h-9 w-64">
                    <SelectValue placeholder="All Reason Codes" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={ALL_REASONS}>All Reason Codes</SelectItem>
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
              emptyDescription="Every interval read in this batch passed Pre-VEE validation cleanly."
            />
          </CardContent>
        </Card>
      ) : null}

      <AuditedActionDialog
        open={reprocessOpen && selectedBatchId.length > 0}
        onOpenChange={setReprocessOpen}
        title="Reprocess Pre-VEE Quarantine (Stage 2)"
        description="Starts an audited Temporal workflow to re-validate quarantined rows against updated MeterAsset and DST reference data."
        targetLabel="AMI Batch"
        targetId={selectedBatchId}
        confirmLabel="Start Audited Reprocess"
        isPending={reprocessMutation.isPending}
        problem={reprocessProblem}
        onConfirm={async ({ reason }) => {
          if (!selectedBatchId) {
            return false;
          }
          const result = await reprocessMutation.mutateAsync({
            batchId: selectedBatchId,
            reason,
          });
          return result.ok;
        }}
      />

      <RawSnippetSheet target={snippetTarget} onClose={() => setSnippetTarget(null)} />
    </div>
  );
}
