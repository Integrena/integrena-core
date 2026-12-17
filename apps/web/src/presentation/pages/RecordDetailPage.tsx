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
import { ArrowUpRight, Link2, Lock, RefreshCw } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useConnectionEntityRecordDetail,
  useDataEntityRecordDetail,
  useOperatorSession,
  useWorkflowDetail,
} from '../../application';
import {
  canOperateCockpit,
  type DataRecordGemEntry,
  KnownDataEntityKey,
  ReplayStage,
  ReplayTargetType,
  PlatformCapability,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatRecordValueNode,
  mapOpsStatusTone,
  ReadOnlyFieldGrid,
  RecordPipelinePanel,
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
  const linkedWorkflowId = detail?.lineage.workflowId ?? '';
  const workflowDetailQuery = useWorkflowDetail(linkedWorkflowId);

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
      const badgeNodes: React.ReactNode[] = [];
      if (col.primary) {
        badgeNodes.push(
          <Badge key="pk" variant="outline" className="h-4 px-1 font-mono text-[10px] leading-none">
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
        badge: badgeNodes.length > 0 ? <span className="inline-flex items-center gap-1">{badgeNodes}</span> : undefined,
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
        key: 'meterSerial',
        label: 'Meter Serial',
        value:
          detail.entityKey === KnownDataEntityKey.METER_ASSETS
            ? null
            : (lin.meterSerial ?? null),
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
          <>
            {linkedWorkflowId ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="gap-1.5"
                onClick={() =>
                  onNavigate({
                    to: '/workflows/$workflowId',
                    workflowId: linkedWorkflowId,
                  })
                }
              >
                <span>Open Batch Pipeline</span>
                <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
              </Button>
            ) : null}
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
          </>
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
            Grant the {PlatformCapability.PII_VIEWER} capability to inspect unmasked customer
            attributes (audited).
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
            <RecordPipelinePanel
              rawEvent={detail.lineage.rawEvent}
              workflowId={linkedWorkflowId || null}
              workflowDetail={workflowDetailQuery.data ?? null}
              isLoadingWorkflow={workflowDetailQuery.isLoading}
              batches={detail.lineage.batches}
              traces={detail.lineage.traces}
              deliveries={detail.lineage.deliveries}
              recordFocusId={detail.recordId}
              recordFocusExternalId={externalRecordKey}
              fallbackSourceSystem={fallbackSourceSystem}
              fallbackReceivedAtUtc={fallbackReceivedAtUtc}
              showOpenBatchButton
              showOpenDeliveryLink
              canReplay={canReplay}
              onReplayDelivery={(dlv) => {
                const primaryTrace = detail.lineage.traces[0];
                setReplaySeed({
                  targetId: dlv.id,
                  targetType: ReplayTargetType.RECORD,
                  targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
                  correlationId: dlv.correlationId ?? primaryTrace?.correlationId ?? null,
                  originalTraceId: primaryTrace?.traceId ?? null,
                });
              }}
              onNavigate={onNavigate}
            />
          </TabsContent>
        </Tabs>
      ) : null}

      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}
