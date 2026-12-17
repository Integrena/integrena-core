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
} from '@integrena/ui';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { RefreshCw, RotateCcw, Send } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import {
  useDebouncedValue,
  useDeliveries,
  useOperatorSession,
  useReplayDelivery,
} from '../../application';
import {
  canExecuteReplay,
  type DeliveryLedgerItem,
  DeliveryStatus,
  PlatformCapability,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  formatInteger,
  mapOpsStatusTone,
} from '../shared';

export interface DeliveriesPageProps {
  readonly initialCorrelationId?: string;
  readonly onNavigate?: CockpitNavigateFn;
}

const ALL_STATUS = '__ALL__';

export function DeliveriesPage({
  initialCorrelationId = '',
  onNavigate,
}: DeliveriesPageProps): React.JSX.Element {
  const { capabilities, orgUnitId } = useOperatorSession();
  const canReplay = canExecuteReplay(capabilities);

  const [statusFilter, setStatusFilter] = useState<string>(ALL_STATUS);
  const [targetSearch, setTargetSearch] = useState<string>('');
  const [correlationFilter, setCorrelationFilter] = useState<string>(initialCorrelationId);
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });
  const [replayTarget, setReplayTarget] = useState<DeliveryLedgerItem | null>(null);

  useEffect(() => {
    setCorrelationFilter(initialCorrelationId);
  }, [initialCorrelationId]);

  const debouncedTarget = useDebouncedValue(targetSearch.trim(), 300);
  const debouncedCorrelation = useDebouncedValue(correlationFilter.trim(), 300);

  const deliveriesQuery = useDeliveries({
    status:
      statusFilter === ALL_STATUS
        ? undefined
        : Object.values(DeliveryStatus).find((s) => s === statusFilter),
    targetSystem: debouncedTarget || undefined,
    correlationId: debouncedCorrelation || undefined,
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
  });

  const replayDeliveryMutation = useReplayDelivery();
  const resetReplayDelivery = replayDeliveryMutation.reset;

  const columns = useMemo<readonly ColumnDef<DeliveryLedgerItem, unknown>[]>(
    () => [
      {
        accessorKey: 'targetSystem',
        header: 'Target System',
        cell: ({ row }) => (
          <div className="space-y-0.5">
            <div className="font-mono text-xs font-semibold text-foreground">
              {row.original.targetSystem}
            </div>
            <div className="font-mono text-xs text-muted-foreground">
              {row.original.transport}
              {row.original.sourceRefId ? ` · ${row.original.sourceRefId}` : ''}
            </div>
          </div>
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
        id: 'attempts',
        header: 'HTTP / Attempts',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums">
            {row.original.httpStatusCode ?? '—'} · {formatInteger(row.original.attemptCount)}x
          </span>
        ),
      },
      {
        accessorKey: 'recordCount',
        header: 'Records',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums">
            {formatInteger(row.original.recordCount)}
          </span>
        ),
      },
      {
        accessorKey: 'externalAckId',
        header: 'External ACK / Error',
        cell: ({ row }) => {
          if (row.original.externalAckId) {
            return <CopyableIdPill value={row.original.externalAckId} truncateLength={18} />;
          }
          if (row.original.errorCode) {
            return (
              <div className="max-w-xs space-y-0.5">
                <span className="font-mono text-xs font-semibold text-status-critical-fg">
                  {row.original.errorCode}
                </span>
                {row.original.errorDetail ? (
                  <p
                    title={row.original.errorDetail}
                    className="truncate text-xs text-muted-foreground"
                  >
                    {row.original.errorDetail}
                  </p>
                ) : null}
              </div>
            );
          }
          return <span className="text-xs text-muted-foreground">—</span>;
        },
      },
      {
        accessorKey: 'createdAtUtc',
        header: 'Created',
        cell: ({ row }) => (
          <span
            title={formatUtcTimestamp(row.original.createdAtUtc)}
            className="font-mono text-xs tabular-nums text-foreground"
          >
            {formatLocalTimestamp(row.original.createdAtUtc)}
          </span>
        ),
      },
      {
        id: 'actions',
        header: 'Stage 3 Replay',
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => {
          const isImmutable =
            row.original.status === DeliveryStatus.DELIVERED ||
            row.original.status === DeliveryStatus.IN_FLIGHT;
          return (
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={!canReplay || isImmutable}
              title={
                !canReplay
                  ? `Requires ${PlatformCapability.OPS_REPLAY_ADMIN} capability`
                  : isImmutable
                    ? 'Delivered or in-flight egress records cannot be replayed'
                    : 'Replay failed delivery with mandatory audit reason'
              }
              onClick={() => {
                resetReplayDelivery();
                setReplayTarget(row.original);
              }}
              className="h-7 gap-1.5 text-xs"
            >
              <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Replay</span>
            </Button>
          );
        },
      },
    ],
    [canReplay, resetReplayDelivery],
  );

  const replayProblem =
    replayDeliveryMutation.data && !replayDeliveryMutation.data.ok
      ? replayDeliveryMutation.data.error
      : null;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Deliveries"
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={deliveriesQuery.isFetching}
            onClick={() => void deliveriesQuery.refetch()}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${deliveriesQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={deliveriesQuery.problem}
        onRetry={() => void deliveriesQuery.refetch()}
        titlePrefix="Delivery Ledger Query Failed"
      />

      <DataTable
        ariaLabel="Outbound delivery ledger"
        data={deliveriesQuery.data?.items ?? []}
        columns={columns}
        getRowId={(row) => row.id}
        onRowClick={
          onNavigate
            ? (row) => onNavigate({ to: '/deliveries/$deliveryId', deliveryId: row.id })
            : undefined
        }
        isLoading={deliveriesQuery.isLoading}
        manualPagination
        pagination={pagination}
        onPaginationChange={setPagination}
        totalRowCount={deliveriesQuery.data?.totalCount ?? 0}
        filterResetKey={`${orgUnitId}|${statusFilter}|${debouncedTarget}|${debouncedCorrelation}`}
        searchValue={targetSearch}
        onSearchChange={setTargetSearch}
        searchPlaceholder="Filter by target system (e.g. oracle_mdm, oms)..."
        searchAriaLabel="Filter by target system"
        hasActiveFilters={
          statusFilter !== ALL_STATUS ||
          targetSearch.trim().length > 0 ||
          correlationFilter.trim().length > 0
        }
        onClearFilters={() => {
          setStatusFilter(ALL_STATUS);
          setTargetSearch('');
          setCorrelationFilter('');
        }}
        filterSlot={
          <div className="flex flex-wrap items-center gap-2">
            <Select value={statusFilter} onValueChange={setStatusFilter}>
              <SelectTrigger aria-label="Filter delivery status" className="h-9 w-44">
                <SelectValue placeholder="All Statuses" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ALL_STATUS}>All Statuses</SelectItem>
                {Object.values(DeliveryStatus).map((status) => (
                  <SelectItem key={status} value={status}>
                    {status}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            <Input
              aria-label="Filter by correlation ID"
              className="h-9 w-52 font-mono text-xs"
              placeholder="Correlation ID..."
              value={correlationFilter}
              onChange={(event) => setCorrelationFilter(event.target.value)}
            />
          </div>
        }
        emptyIcon={<Send aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No outbound deliveries recorded"
      />

      <AuditedActionDialog
        open={replayTarget !== null}
        onOpenChange={(open) => (!open ? setReplayTarget(null) : undefined)}
        title="Replay Outbound Delivery (Stage 3)"
        description="Re-dispatches the normalized payload to the downstream system."
        targetLabel="Delivery Record"
        targetId={replayTarget?.id ?? ''}
        confirmLabel="Trigger Audited Replay"
        showIdempotencyKey
        isPending={replayDeliveryMutation.isPending}
        problem={replayProblem}
        onConfirm={async ({ reason, idempotencyKey }) => {
          if (!replayTarget) {
            return false;
          }
          const result = await replayDeliveryMutation.mutateAsync({
            deliveryId: replayTarget.id,
            reason,
            idempotencyKey,
          });
          return result.ok;
        }}
      />
    </div>
  );
}
