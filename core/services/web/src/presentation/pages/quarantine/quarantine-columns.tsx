import {
  Button,
  CopyableIdPill,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { FileCode2 } from 'lucide-react';
import type { BatchManifest, QuarantineRow } from '../../../domain';
import {
  clampRawSnippetLength,
  formatBytesCompact,
  formatInteger,
  mapOpsStatusTone,
  type RawSnippetTarget,
} from '../../shared';

export function buildBatchColumns(
  onInspectSnippet: (target: RawSnippetTarget) => void,
): readonly ColumnDef<BatchManifest, unknown>[] {
  return [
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
            onInspectSnippet({
              batchId: row.original.id,
              totalBytes: row.original.bronzeBytes,
              label: `Raw payload snippet for ${row.original.id}`,
            })
          }
          className="h-7 gap-1 text-xs"
        >
          <FileCode2 aria-hidden="true" className="h-3.5 w-3.5" />
          <span>Raw</span>
        </Button>
      ),
    },
  ];
}

export function buildQuarantineColumns({
  selectedBatchId,
  selectedBatchBronzeBytes,
  onInspectSnippet,
}: {
  readonly selectedBatchId: string;
  readonly selectedBatchBronzeBytes: number | undefined;
  readonly onInspectSnippet: (target: RawSnippetTarget) => void;
}): readonly ColumnDef<QuarantineRow, unknown>[] {
  return [
    {
      accessorKey: 'meterSerial',
      header: 'Meter Serial',
      cell: ({ row }) => <CopyableIdPill value={row.original.meterSerial} />,
    },
    {
      accessorKey: 'reasonCode',
      header: 'Reason Code',
      cell: ({ row }) => <StatusBadge label={row.original.reasonCode} tone={StatusTone.WARNING} />,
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
      header: 'Interval',
      cell: ({ row }) => (
        <span
          title={
            row.original.intervalStartUtc
              ? formatUtcTimestamp(row.original.intervalStartUtc)
              : undefined
          }
          className="font-mono text-xs tabular-nums text-foreground"
        >
          {row.original.intervalStartUtc
            ? formatLocalTimestamp(row.original.intervalStartUtc)
            : '—'}
        </span>
      ),
    },
    {
      id: 'rawSnippet',
      header: 'Raw Payload',
      meta: { stopRowClick: true, cellClassName: 'text-right' },
      cell: ({ row }) => (
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={!selectedBatchId}
          onClick={() =>
            onInspectSnippet({
              batchId: selectedBatchId,
              offset: Math.max(0, row.original.rawByteOffset ?? 0),
              length: clampRawSnippetLength(row.original.rawByteLength ?? 2048),
              totalBytes: selectedBatchBronzeBytes,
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
  ];
}
