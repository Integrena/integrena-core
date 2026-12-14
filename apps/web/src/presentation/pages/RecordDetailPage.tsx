import {
  Alert,
  AlertDescription,
  AlertTitle,
  Badge,
  Button,
  CopyableIdPill,
  DataTable,
  FormSection,
  PageHeader,
  Skeleton,
  StatusBadge,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import {
  Activity,
  ArrowUpRight,
  Link2,
  Lock,
  Package,
  RefreshCw,
  RotateCcw,
  Send,
} from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useConnectionEntityRecordDetail,
  useDataEntityRecordDetail,
  useOperatorSession,
} from '../../application';
import {
  canOperateCockpit,
  type DataRecordGemEntry,
  DeliveryStatus,
  KnownDataEntityKey,
  type LineageBatchSummary,
  type LineageDeliverySummary,
  type LineageTraceItem,
  ReplayStage,
  ReplayTargetType,
  UtilityCapability,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatBytesCompact,
  formatInteger,
  formatLayerLabel,
  formatRecordValueNode,
  mapOpsStatusTone,
  ReadOnlyFieldGrid,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';

export interface RecordDetailConnectionScope {
  readonly connectionId: string;
  readonly entityId: string;
  readonly entityLabel?: string;
}

export type RecordDetailPageProps =
  | {
      readonly entityKey: string;
      readonly recordId: string;
      readonly connectionScope?: undefined;
      readonly onNavigate: CockpitNavigateFn;
    }
  | {
      readonly entityKey?: undefined;
      readonly recordId: string;
      readonly connectionScope: RecordDetailConnectionScope;
      readonly onNavigate: CockpitNavigateFn;
    };

export function RecordDetailPage(props: RecordDetailPageProps): React.JSX.Element {
  const { recordId, connectionScope, onNavigate } = props;
  const entityKey = props.connectionScope ? '' : props.entityKey;
  const { capabilities } = useOperatorSession();
  const canReplay = canOperateCockpit(capabilities);
  const connDetailQuery = useConnectionEntityRecordDetail(
    connectionScope?.connectionId ?? '',
    connectionScope?.entityId ?? '',
    connectionScope ? recordId : '',
  );
  const explorerDetailQuery = useDataEntityRecordDetail(
    connectionScope ? '' : entityKey,
    connectionScope ? '' : recordId,
  );
  const detailQuery = connectionScope ? connDetailQuery : explorerDetailQuery;
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  const detail = detailQuery.data;

  const displayTitle = useMemo(() => {
    if (!detail) return `Record ${recordId}`;
    const primaryCol = detail.columns.find((c) => c.primary);
    const primaryVal = primaryCol ? detail.data[primaryCol.key] : undefined;
    if (typeof primaryVal === 'string' && primaryVal.trim().length > 0) {
      return primaryVal;
    }
    return detail.recordId;
  }, [detail, recordId]);

  const recordFieldItems = useMemo(() => {
    if (!detail) return [];
    const seen = new Set<string>();
    const items = detail.columns.map((col) => {
      seen.add(col.key);
      return {
        key: col.key,
        label: col.label,
        badge:
          col.pii && detail.piiMasked ? (
            <Lock
              role="img"
              aria-label="Masked field"
              className="h-3 w-3 text-status-warning-fg"
            />
          ) : undefined,
        value: formatRecordValueNode(detail.data[col.key]),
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
  }, [detail]);

  const cimContextItems = useMemo(() => {
    if (!detail) return [];
    const lin = detail.lineage;
    const candidates: readonly {
      readonly key: string;
      readonly label: string;
      readonly value: string | null;
      readonly onOpen?: (val: string) => void;
    }[] = [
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
        onOpen: (val) => onNavigate({ to: '/outages', feederId: val }),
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
  }, [detail, onNavigate]);

  const gemColumns = useMemo<ColumnDef<DataRecordGemEntry>[]>(
    () => [
      {
        accessorKey: 'externalSystem',
        header: 'External System',
        cell: ({ row }) => (
          <span className="text-sm font-semibold text-foreground">
            {row.original.externalSystem}
          </span>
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
    ],
    [],
  );

  const batchColumns = useMemo<ColumnDef<LineageBatchSummary>[]>(
    () => [
      {
        accessorKey: 'id',
        header: 'Batch ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.id} />,
      },
      {
        accessorKey: 'hesVendor',
        header: 'Source',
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
        header: 'Rows',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums text-muted-foreground">
            {formatInteger(row.original.validRowCount)}/{formatInteger(row.original.rawRowCount)} valid
          </span>
        ),
      },
      {
        id: 'openBatch',
        header: () => <span className="sr-only">Open</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-1"
            onClick={() =>
              onNavigate({
                to: '/explorer',
                entityKey: KnownDataEntityKey.INTERVAL_READINGS,
                batchId: row.original.id,
              })
            }
          >
            <span>Inspect Readings</span>
            <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
          </Button>
        ),
      },
    ],
    [onNavigate],
  );

  const deliveryColumns = useMemo<ColumnDef<LineageDeliverySummary>[]>(
    () => [
      {
        accessorKey: 'targetSystem',
        header: 'Target',
        cell: ({ row }) => (
          <span className="text-sm font-semibold text-foreground">
            {row.original.targetSystem}
          </span>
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
        meta: { cellClassName: 'font-mono text-sm tabular-nums' },
        cell: ({ row }) => row.original.httpStatusCode ?? '—',
      },
      {
        accessorKey: 'externalAckId',
        header: 'External ACK',
        cell: ({ row }) =>
          row.original.externalAckId ? (
            <CopyableIdPill value={row.original.externalAckId} />
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          ),
      },
      {
        id: 'action',
        header: () => <span className="sr-only">Action</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => {
          const dlv = row.original;
          if (dlv.status !== DeliveryStatus.FAILED && dlv.status !== DeliveryStatus.RETRYING) {
            return null;
          }
          const primaryTrace = detail?.lineage.traces[0];
          return (
            <Button
              type="button"
              size="xs"
              disabled={!canReplay}
              title={
                !canReplay
                  ? `Requires ${UtilityCapability.OPS_OPERATOR} capability to trigger replay`
                  : undefined
              }
              onClick={() =>
                setReplaySeed({
                  targetId: dlv.id,
                  targetType: ReplayTargetType.RECORD,
                  targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
                  correlationId: primaryTrace?.correlationId ?? null,
                  originalTraceId: primaryTrace?.traceId ?? null,
                })
              }
              className="gap-1"
            >
              <RotateCcw aria-hidden="true" className="h-3 w-3" />
              <span>Replay</span>
            </Button>
          );
        },
      },
    ],
    [canReplay, detail?.lineage.traces],
  );

  const traceColumns = useMemo<ColumnDef<LineageTraceItem>[]>(
    () => [
      {
        accessorKey: 'traceId',
        header: 'Trace ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.traceId} />,
      },
      {
        accessorKey: 'primaryLayer',
        header: 'Stage',
        cell: ({ row }) => (
          <span className="text-xs font-medium text-foreground">
            {formatLayerLabel(row.original.primaryLayer)}
          </span>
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
        accessorKey: 'replayCount',
        header: 'Replays',
        meta: { cellClassName: 'font-mono text-xs tabular-nums' },
        cell: ({ row }) => row.original.replayCount,
      },
      {
        id: 'openLineage',
        header: () => <span className="sr-only">Open Lineage</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-1"
            onClick={() => onNavigate({ to: '/lineage', q: row.original.traceId })}
          >
            <span>Open Lineage</span>
            <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
          </Button>
        ),
      },
    ],
    [onNavigate],
  );

  const lifecycleBadgeValue =
    typeof detail?.data['lifecycle_status'] === 'string'
      ? detail.data['lifecycle_status']
      : typeof detail?.data['status'] === 'string'
        ? detail.data['status']
        : null;

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            <span>{displayTitle}</span>
            {lifecycleBadgeValue ? (
              <StatusBadge
                label={lifecycleBadgeValue}
                tone={mapOpsStatusTone(lifecycleBadgeValue)}
              />
            ) : null}
          </span>
        }
        backButton={
          connectionScope
            ? {
                label: connectionScope.entityLabel
                  ? `Back to ${connectionScope.entityLabel}`
                  : 'Back to Entity',
                onClick: () =>
                  onNavigate({
                    to: '/connections/$connectionId/entities/$entityId',
                    connectionId: connectionScope.connectionId,
                    entityId: connectionScope.entityId,
                  }),
              }
            : {
                label: 'Back to Data Explorer',
                onClick: () =>
                  onNavigate({ to: '/explorer', entityKey: detail?.entityKey ?? entityKey }),
              }
        }
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={detailQuery.isFetching}
            onClick={() => void detailQuery.refetch()}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${detailQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem}
        onRetry={() => void detailQuery.refetch()}
      />

      {detail?.piiMasked ? (
        <Alert className="border-status-warning-border bg-status-warning-bg">
          <Lock aria-hidden="true" className="h-4 w-4 text-status-warning-fg" />
          <AlertTitle className="text-sm font-medium text-foreground">
            Protected Personal Information Masked
          </AlertTitle>
          <AlertDescription className="text-xs text-muted-foreground">
            Grant the {UtilityCapability.PII_VIEWER} capability to inspect unmasked customer attributes (audited).
          </AlertDescription>
        </Alert>
      ) : null}

      {detailQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-10 w-64 rounded-lg" />
          <Skeleton className="h-56 w-full rounded-lg" />
        </div>
      ) : null}

      {detail ? (
        <Tabs
          key={`${
            connectionScope
              ? `${connectionScope.connectionId}:${connectionScope.entityId}`
              : (detail.entityKey ?? entityKey)
          }:${recordId}`}
          defaultValue="data"
          className="w-full space-y-6"
        >
          <TabsList variant="underline">
            <TabsTrigger value="data" variant="underline">
              Data
            </TabsTrigger>
            <TabsTrigger value="pipeline" variant="underline">
              Pipeline
            </TabsTrigger>
          </TabsList>

          <TabsContent value="data" className="m-0 space-y-6 outline-none">
            <FormSection title="Record Fields">
              {recordFieldItems.length > 0 ? (
                <ReadOnlyFieldGrid items={recordFieldItems} />
              ) : (
                <p className="text-xs text-muted-foreground">No fields available.</p>
              )}
            </FormSection>

            {cimContextItems.length > 0 ? (
              <FormSection title="Linked Domain Context">
                <ReadOnlyFieldGrid items={cimContextItems} />
              </FormSection>
            ) : null}

            {detail.lineage.gemEntries.length > 0 ? (
              <FormSection title={`Identity Crosswalk (${detail.lineage.gemEntries.length})`}>
                <DataTable
                  variant="grid"
                  maxHeight="none"
                  columns={gemColumns}
                  data={detail.lineage.gemEntries}
                  getRowId={(g) => `${g.externalSystem}:${g.externalId}`}
                  ariaLabel="Identity crosswalk entries"
                  emptyIcon={<Link2 aria-hidden="true" className="h-5 w-5" />}
                  emptyTitle="No crosswalk entries"
                />
              </FormSection>
            ) : null}
          </TabsContent>

          <TabsContent value="pipeline" className="m-0 space-y-6 outline-none">
            {detail.lineage.rawEvent ? (
              <FormSection title="Inbound Event Ledger">
                <ReadOnlyFieldGrid
                  items={[
                    {
                      key: 'id',
                      label: 'Event ID',
                      value: <CopyableIdPill value={detail.lineage.rawEvent.id} />,
                    },
                    {
                      key: 'sourceSystem',
                      label: 'Source System',
                      value: detail.lineage.rawEvent.sourceSystem,
                    },
                    {
                      key: 'eventType',
                      label: 'Event Type',
                      value: detail.lineage.rawEvent.eventType,
                    },
                    {
                      key: 'status',
                      label: 'Status',
                      value: (
                        <StatusBadge
                          label={detail.lineage.rawEvent.status}
                          tone={mapOpsStatusTone(detail.lineage.rawEvent.status)}
                        />
                      ),
                    },
                    {
                      key: 'payloadBytes',
                      label: 'Payload Size',
                      value: formatBytesCompact(detail.lineage.rawEvent.payloadBytes),
                    },
                    {
                      key: 'payloadSha256',
                      label: 'SHA-256',
                      value: <CopyableIdPill value={detail.lineage.rawEvent.payloadSha256} />,
                    },
                  ]}
                />
              </FormSection>
            ) : null}

            {detail.lineage.batches.length > 0 ? (
              <FormSection title={`Linked Batches (${detail.lineage.batches.length})`}>
                <DataTable
                  variant="grid"
                  maxHeight="none"
                  columns={batchColumns}
                  data={detail.lineage.batches}
                  getRowId={(b) => b.id}
                  ariaLabel="Record linked batches"
                  emptyIcon={<Package aria-hidden="true" className="h-5 w-5" />}
                  emptyTitle="No linked batches"
                />
              </FormSection>
            ) : null}

            <FormSection title={`Outbound Deliveries (${detail.lineage.deliveries.length})`}>
              <DataTable
                variant="grid"
                maxHeight="none"
                columns={deliveryColumns}
                data={detail.lineage.deliveries}
                getRowId={(d) => d.id}
                ariaLabel="Record outbound deliveries"
                emptyIcon={<Send aria-hidden="true" className="h-5 w-5" />}
                emptyTitle="No outbound deliveries"
              />
            </FormSection>

            {detail.lineage.traces.length > 0 ? (
              <FormSection title={`Execution Traces (${detail.lineage.traces.length})`}>
                <DataTable
                  variant="grid"
                  maxHeight="none"
                  columns={traceColumns}
                  data={detail.lineage.traces}
                  getRowId={(t) => t.traceId}
                  ariaLabel="Record execution traces"
                  emptyIcon={<Activity aria-hidden="true" className="h-5 w-5" />}
                  emptyTitle="No traces recorded"
                />
              </FormSection>
            ) : null}
          </TabsContent>
        </Tabs>
      ) : null}

      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}
