import { Button, DataTable, PageHeader } from '@integrena/ui';
import type { PaginationState } from '@tanstack/react-table';
import { AlertTriangle, RefreshCw } from 'lucide-react';
import React, { useEffect, useMemo, useRef, useState } from 'react';
import {
  useBatches,
  useBatchQuarantine,
  useOperatorSession,
  useReprocessQuarantine,
} from '../../application';
import { canOperateCockpit } from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  RawSnippetSheet,
  type RawSnippetTarget,
} from '../shared';
import { QuarantineRowsCard } from './quarantine/QuarantineRowsCard';
import { buildBatchColumns, buildQuarantineColumns } from './quarantine/quarantine-columns';
import { ALL_QUARANTINE_REASONS, buildQuarantineCsv } from './quarantine/quarantine-csv';

export { buildQuarantineCsv };

export interface QuarantineWorkbenchPageProps {
  readonly initialBatchId?: string;
}

export function QuarantineWorkbenchPage({
  initialBatchId = '',
}: QuarantineWorkbenchPageProps): React.JSX.Element {
  const { capabilities, orgUnitId } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);

  const [selectedBatchId, setSelectedBatchId] = useState<string>(initialBatchId);
  const [reasonFilter, setReasonFilter] = useState<string>(ALL_QUARANTINE_REASONS);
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
          reasonCode: reasonFilter === ALL_QUARANTINE_REASONS ? undefined : reasonFilter,
          limit: quarantinePagination.pageSize,
          offset: quarantinePagination.pageIndex * quarantinePagination.pageSize,
        }
      : null,
  );

  const reprocessMutation = useReprocessQuarantine();
  const quarantineRows = quarantineQuery.data?.rows ?? [];

  const handleExportCsv = () => {
    if (quarantineRows.length === 0 || !selectedBatchId) {
      return;
    }
    const csv = buildQuarantineCsv(quarantineRows);
    const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = url;
    anchor.download = `quarantine-${selectedBatchId}.csv`;
    anchor.click();
    globalThis.setTimeout(() => URL.revokeObjectURL(url), 1_000);
  };

  const batchColumns = useMemo(() => buildBatchColumns(setSnippetTarget), []);
  const quarantineColumns = useMemo(
    () =>
      buildQuarantineColumns({
        selectedBatchId,
        selectedBatchBronzeBytes: selectedBatch?.bronzeBytes,
        onInspectSnippet: setSnippetTarget,
      }),
    [selectedBatch?.bronzeBytes, selectedBatchId],
  );

  const reprocessProblem =
    reprocessMutation.data && !reprocessMutation.data.ok ? reprocessMutation.data.error : null;
  const isRefreshing = batchesQuery.isFetching || quarantineQuery.isFetching;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Quarantine"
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
        <QuarantineRowsCard
          orgUnitId={orgUnitId}
          selectedBatchId={selectedBatchId}
          selectedBatch={selectedBatch}
          quarantineRows={quarantineRows}
          totalCount={quarantineQuery.data?.totalCount ?? 0}
          columns={quarantineColumns}
          pagination={quarantinePagination}
          onPaginationChange={setQuarantinePagination}
          reasonFilter={reasonFilter}
          onReasonFilterChange={setReasonFilter}
          isLoading={quarantineQuery.isLoading}
          isError={quarantineQuery.isError}
          problem={quarantineQuery.problem}
          canOperate={canOperate}
          onRetry={() => void quarantineQuery.refetch()}
          onExportCsv={handleExportCsv}
          onOpenReprocess={() => {
            reprocessMutation.reset();
            setReprocessOpen(true);
          }}
        />
      ) : null}

      <AuditedActionDialog
        open={reprocessOpen && selectedBatchId.length > 0}
        onOpenChange={setReprocessOpen}
        title="Reprocess Quarantined Records (Stage 2)"
        description="Starts an audited workflow to re-validate quarantined rows against updated meter and calendar reference data."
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
