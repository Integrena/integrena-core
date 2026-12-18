import {
  Badge,
  Button,
  CopyableIdPill,
  DataTableColumnHeader,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { ArrowUpRight, FileCode2, RotateCcw } from 'lucide-react';
import {
  type LineageBatchSummary,
  type LineageDeliverySummary,
  PlatformCapability,
  ReplayStage,
  ReplayTargetType,
} from '../../../domain';
import {
  type CockpitNavigateFn,
  formatInteger,
  mapOpsStatusTone,
  type RawSnippetTarget,
  type ReplaySeed,
} from '../../shared';

interface LineageColumnContext {
  readonly canOperate: boolean;
  readonly verifiedCorrelationId: string | null;
  readonly primaryTraceId: string | null;
  readonly onInspectSnippet: (target: RawSnippetTarget) => void;
  readonly onReplaySeed: (seed: ReplaySeed) => void;
  readonly onNavigate?: CockpitNavigateFn;
}

export function buildLineageBatchColumns({
  canOperate,
  verifiedCorrelationId,
  primaryTraceId,
  onInspectSnippet,
  onReplaySeed,
  onNavigate,
}: LineageColumnContext): ColumnDef<LineageBatchSummary>[] {
  return [
    {
      accessorKey: 'id',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Batch ID" />,
      cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={22} />,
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
      meta: { cellClassName: 'font-mono text-xs tabular-nums' },
      cell: ({ row }) => (
        <span>
          {formatInteger(row.original.rawRowCount)} / {formatInteger(row.original.validRowCount)} /{' '}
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
      accessorKey: 'bronzeSha256',
      header: 'Payload SHA-256',
      cell: ({ row }) => <CopyableIdPill value={row.original.bronzeSha256} truncateLength={14} />,
    },
    {
      id: 'actions',
      header: () => <span className="sr-only">Actions</span>,
      meta: { stopRowClick: true, cellClassName: 'text-right' },
      cell: ({ row }) => {
        const batch = row.original;
        return (
          <div className="inline-flex flex-wrap items-center justify-end gap-1.5">
            {onNavigate && batch.quarantinedRowCount > 0 ? (
              <Button
                type="button"
                variant="ghost"
                size="xs"
                onClick={() => onNavigate({ to: '/quarantine', batchId: batch.id })}
                className="gap-1"
              >
                <span>Quarantine</span>
                <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
              </Button>
            ) : null}
            <Button
              type="button"
              variant="outline"
              size="xs"
              onClick={() =>
                onInspectSnippet({
                  batchId: batch.id,
                  label: `Raw payload for ${batch.id}`,
                })
              }
              className="gap-1"
            >
              <FileCode2 aria-hidden="true" className="h-3 w-3" />
              <span>Raw Snippet</span>
            </Button>
            <Button
              type="button"
              variant="outline"
              size="xs"
              disabled={!canOperate}
              title={
                !canOperate ? `Requires ${PlatformCapability.OPS_OPERATOR} capability` : undefined
              }
              onClick={() =>
                onReplaySeed({
                  targetId: batch.id,
                  targetType: ReplayTargetType.BATCH,
                  targetStage:
                    batch.quarantinedRowCount > 0
                      ? ReplayStage.STAGE_2_QUARANTINE
                      : ReplayStage.STAGE_1_BRONZE_RAW,
                  correlationId: verifiedCorrelationId,
                  originalTraceId: primaryTraceId,
                })
              }
              className="gap-1"
            >
              <RotateCcw aria-hidden="true" className="h-3 w-3" />
              <span>Surgical Replay</span>
            </Button>
          </div>
        );
      },
    },
  ];
}

export function buildLineageDeliveryColumns({
  canOperate,
  verifiedCorrelationId,
  primaryTraceId,
  onReplaySeed,
}: Omit<LineageColumnContext, 'onInspectSnippet' | 'onNavigate'>): ColumnDef<LineageDeliverySummary>[] {
  return [
    {
      accessorKey: 'id',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Delivery ID" />,
      cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={20} />,
    },
    {
      accessorKey: 'targetSystem',
      header: 'Target / Transport',
      cell: ({ row }) => (
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="font-mono text-xs font-medium">{row.original.targetSystem}</span>
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.transport}
          </Badge>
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
      accessorKey: 'httpStatusCode',
      header: 'HTTP',
      meta: { cellClassName: 'font-mono text-xs tabular-nums' },
      cell: ({ row }) => row.original.httpStatusCode ?? '—',
    },
    {
      id: 'ackOrError',
      header: 'ACK / Error',
      cell: ({ row }) =>
        row.original.externalAckId ? (
          <CopyableIdPill value={row.original.externalAckId} prefixLabel="ACK" />
        ) : row.original.errorCode ? (
          <span className="font-mono text-xs font-semibold text-status-critical-fg">
            {row.original.errorCode}
          </span>
        ) : (
          <span className="text-xs text-muted-foreground">—</span>
        ),
    },
    {
      id: 'action',
      header: () => <span className="sr-only">Action</span>,
      meta: { stopRowClick: true, cellClassName: 'text-right' },
      cell: ({ row }) => (
        <Button
          type="button"
          variant="outline"
          size="xs"
          disabled={!canOperate}
          title={
            !canOperate ? `Requires ${PlatformCapability.OPS_OPERATOR} capability` : undefined
          }
          onClick={() =>
            onReplaySeed({
              targetId: row.original.id,
              targetType: ReplayTargetType.RECORD,
              targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
              correlationId: verifiedCorrelationId,
              originalTraceId: primaryTraceId,
            })
          }
          className="gap-1"
        >
          <RotateCcw aria-hidden="true" className="h-3 w-3" />
          <span>Replay Egress</span>
        </Button>
      ),
    },
  ];
}
