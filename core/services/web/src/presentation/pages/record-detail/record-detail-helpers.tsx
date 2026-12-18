import { Badge, Button, CopyableIdPill } from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { ArrowUpRight, Lock } from 'lucide-react';
import React from 'react';
import {
  type DataEntityRecordDetail,
  type DataRecordGemEntry,
  KnownDataEntityKey,
} from '../../../domain';
import { type CockpitNavigateFn, formatRecordValueNode } from '../../shared';

export interface ReadOnlyGridEntry {
  readonly key: string;
  readonly label: string;
  readonly badge?: React.ReactNode;
  readonly value: React.ReactNode;
}

export function buildRecordFieldItems(detail: DataEntityRecordDetail): readonly ReadOnlyGridEntry[] {
  const seen = new Set<string>();
  const items: ReadOnlyGridEntry[] = detail.columns.map((col) => {
    seen.add(col.key);
    const badgeNodes: React.ReactNode[] = [];
    if (col.primary) {
      badgeNodes.push(
        <Badge key="pk" variant="outline" className="h-4 px-1 font-mono text-xs leading-none">
          PK
        </Badge>,
      );
    }
    if (col.pii && detail.piiMasked) {
      badgeNodes.push(
        <Lock
          key="pii"
          role="img"
          aria-label="Masked field"
          className="h-3 w-3 text-status-warning-fg"
        />,
      );
    }
    return {
      key: col.key,
      label: col.label,
      badge:
        badgeNodes.length > 0 ? (
          <span className="inline-flex items-center gap-1">{badgeNodes}</span>
        ) : undefined,
      value: formatRecordValueNode(detail.data[col.key], col.dataType),
    };
  });
  for (const [k, val] of Object.entries(detail.data)) {
    if (k === 'id' || seen.has(k)) continue;
    items.push({
      key: k,
      label: k.replaceAll('_', ' ').replace(/\b\w/g, (c) => c.toUpperCase()),
      badge: undefined,
      value: formatRecordValueNode(val),
    });
  }
  return items;
}

export function buildCimContextItems(
  detail: DataEntityRecordDetail,
  onNavigate: CockpitNavigateFn,
): readonly ReadOnlyGridEntry[] {
  const lin = detail.lineage;
  const candidates: readonly {
    readonly key: string;
    readonly label: string;
    readonly value: string | null;
    readonly onOpen?: (val: string) => void;
  }[] = [
    {
      key: 'meterSerial',
      label: 'Meter Serial',
      value:
        detail.entityKey === KnownDataEntityKey.METER_ASSETS ? null : (lin.meterSerial ?? null),
      onOpen: (val) =>
        onNavigate({
          to: '/explorer/$entityKey/$recordId',
          entityKey: KnownDataEntityKey.METER_ASSETS,
          recordId: val,
        }),
    },
    {
      key: 'servicePointCode',
      label: 'Service Point',
      value: lin.servicePointCode,
      onOpen: (val) =>
        onNavigate({
          to: '/explorer/$entityKey/$recordId',
          entityKey: KnownDataEntityKey.SERVICE_POINTS,
          recordId: val,
        }),
    },
    {
      key: 'premiseCode',
      label: 'Premise Code',
      value: lin.premiseCode,
      onOpen: (val) =>
        onNavigate({
          to: '/explorer/$entityKey/$recordId',
          entityKey: KnownDataEntityKey.PREMISES,
          recordId: val,
        }),
    },
    {
      key: 'accountNumber',
      label: 'Account Number',
      value: lin.accountNumber,
      onOpen: (val) =>
        onNavigate({
          to: '/explorer/$entityKey/$recordId',
          entityKey: KnownDataEntityKey.CONSUMERS,
          recordId: val,
        }),
    },
    {
      key: 'hesBinding',
      label: 'HES Binding',
      value: lin.hesVendor
        ? `${lin.hesVendor}${lin.hesEndpointKey ? ` (${lin.hesEndpointKey})` : ''}`
        : null,
    },
    { key: 'hesDeviceId', label: 'HES Device ID', value: lin.hesDeviceId },
    { key: 'substationId', label: 'Substation', value: lin.substationId },
    {
      key: 'feederId',
      label: 'Feeder',
      value: lin.feederId,
      onOpen: (val) =>
        onNavigate({ to: '/explorer', entityKey: KnownDataEntityKey.METER_EVENTS, q: val }),
    },
    { key: 'transformerId', label: 'Transformer', value: lin.transformerId },
  ];

  return candidates.flatMap((c) => {
    if (c.value === null || c.value.trim().length === 0) return [];
    const val = c.value;
    const onOpen = c.onOpen;
    return [
      {
        key: c.key,
        label: c.label,
        value: (
          <div className="inline-flex items-center gap-1">
            <CopyableIdPill value={val} />
            {onOpen ? (
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                aria-label={`Open ${c.label} ${val}`}
                onClick={() => onOpen(val)}
              >
                <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
              </Button>
            ) : null}
          </div>
        ),
      },
    ];
  });
}

export function buildGemColumns(): ColumnDef<DataRecordGemEntry>[] {
  return [
    {
      accessorKey: 'externalSystem',
      header: 'External System',
      cell: ({ row }) => (
        <span className="text-sm font-semibold text-foreground">{row.original.externalSystem}</span>
      ),
    },
    {
      accessorKey: 'entityType',
      header: 'Entity Type',
      cell: ({ row }) => (
        <Badge variant="outline" className="font-mono text-xs">
          {row.original.entityType}
        </Badge>
      ),
    },
    {
      accessorKey: 'externalId',
      header: 'External ID',
      cell: ({ row }) => <CopyableIdPill value={row.original.externalId} />,
    },
  ];
}

export function resolveRecordDisplayTitle(
  detail: DataEntityRecordDetail | undefined,
  recordId: string,
): string {
  if (!detail) return `Record ${recordId}`;
  const primaryCol = detail.columns.find((c) => c.primary);
  const primaryVal = primaryCol ? detail.data[primaryCol.key] : undefined;
  if (typeof primaryVal === 'string' && primaryVal.trim().length > 0) {
    return primaryVal;
  }
  return detail.recordId;
}

export function resolveRecordFallbackMeta(
  detail: DataEntityRecordDetail | undefined,
  displayTitle: string,
) {
  const lifecycleBadgeValue =
    typeof detail?.data['lifecycle_status'] === 'string'
      ? detail.data['lifecycle_status']
      : typeof detail?.data['status'] === 'string'
        ? detail.data['status']
        : null;

  const fallbackSourceSystem =
    typeof detail?.data['hes_vendor'] === 'string'
      ? detail.data['hes_vendor']
      : (detail?.lineage.hesVendor ?? null);

  const fallbackReceivedAtUtc =
    typeof detail?.data['detected_at_utc'] === 'string'
      ? detail.data['detected_at_utc']
      : typeof detail?.data['created_at_utc'] === 'string'
        ? detail.data['created_at_utc']
        : null;

  const externalRecordKey =
    typeof detail?.data['external_event_id'] === 'string'
      ? detail.data['external_event_id']
      : typeof detail?.data['external_order_id'] === 'string'
        ? detail.data['external_order_id']
        : typeof detail?.data['external_work_order_id'] === 'string'
          ? detail.data['external_work_order_id']
          : displayTitle;

  return {
    lifecycleBadgeValue,
    fallbackSourceSystem,
    fallbackReceivedAtUtc,
    externalRecordKey,
  };
}
