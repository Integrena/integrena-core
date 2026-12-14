import {
  Badge,
  Button,
  ConfirmActionDialog,
  CopyableCodeCell,
  DataTable,
  DataTableColumnHeader,
  FormGrid,
  FormRow,
  FormSection,
  formatRelativeTime,
  formatUtcTimestamp,
  Input,
  Label,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
  StatCard,
  StatusBadge,
  StatusTone,
  Switch,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import {
  Clock,
  Database,
  History,
  Layers,
  Loader2,
  Pause,
  Play,
  RefreshCw,
  RotateCcw,
  Settings2,
  Square,
  Table2,
  Trash2,
} from 'lucide-react';
import React, { useCallback, useEffect, useMemo, useState } from 'react';
import {
  useConnectionDetail,
  useConnectionEntityRecords,
  useDebouncedValue,
  useEntityRuns,
  useOperatorSession,
  useOpsToast,
  useRemoveConnectionEntity,
  useResetEntityCheckpoint,
  useSaveConnectionEntities,
  useStopEntitySync,
  useTriggerEntitySync,
} from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  canonicalEntityTypeToDataKey,
  CanonicalSyncEntityType,
  type ConnectionEntityConfig,
  DataEntityStorageTier,
  SyncFromWindow,
  type SyncFromWindowValue,
  SyncMode,
  type SyncModeValue,
  type SyncRun,
  SyncRunStatus,
  SyncStrategy,
  type SyncStrategyValue,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  ConnectorIcon,
  EntityRecordsGrid,
  formatInteger,
  ReadOnlyFieldGrid,
} from '../shared';

export interface EntityDetailPageProps {
  readonly connectionId: string;
  readonly entityId: string;
  readonly onNavigate: CockpitNavigateFn;
}

interface ParsedSchemaField {
  readonly name: string;
  readonly fieldType: string;
  readonly nullable: boolean;
  readonly isPrimaryKey: boolean;
  readonly isCursorField: boolean;
}

const DEFAULT_PAGE_SIZE = 50;

const SCHEDULE_OPTIONS: readonly { readonly value: string; readonly label: string }[] = [
  { value: '5m', label: 'Every 5m' },
  { value: '15m', label: 'Every 15m' },
  { value: '1h', label: 'Hourly' },
  { value: '6h', label: 'Every 6h' },
  { value: '24h', label: 'Daily' },
];

const STRATEGY_LABELS: Record<SyncStrategyValue, string> = {
  INCREMENTAL: 'Incremental',
  FULL_REFRESH: 'Full Refresh',
};

const SYNC_FROM_LABELS: Record<SyncFromWindowValue, string> = {
  ALL: 'All Time',
  LAST_30D: 'Last 30 Days',
  LAST_7D: 'Last 7 Days',
  LAST_24H: 'Last 24 Hours',
  CUSTOM: 'Custom Date',
};

function syncRunTone(status: SyncRun['status']) {
  switch (status) {
    case SyncRunStatus.COMPLETED:
      return StatusTone.HEALTHY;
    case SyncRunStatus.PARTIAL:
      return StatusTone.WARNING;
    case SyncRunStatus.FAILED:
      return StatusTone.CRITICAL;
    case SyncRunStatus.RUNNING:
    case SyncRunStatus.QUEUED:
      return StatusTone.REPLAY;
    case SyncRunStatus.CANCELED:
      return StatusTone.NEUTRAL;
  }
}

function isPlainRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseEntitySchema(schema: Readonly<Record<string, unknown>>): {
  readonly primaryKey: string | null;
  readonly cursorField: string | null;
  readonly fields: readonly ParsedSchemaField[];
} {
  const primaryKey =
    typeof schema['primary_key'] === 'string' && schema['primary_key'].trim().length > 0
      ? schema['primary_key'].trim()
      : null;
  const cursorField =
    typeof schema['cursor_field'] === 'string' && schema['cursor_field'].trim().length > 0
      ? schema['cursor_field'].trim()
      : null;
  const rawFields = Array.isArray(schema['fields']) ? schema['fields'] : [];
  const fields: ParsedSchemaField[] = [];
  for (const raw of rawFields) {
    if (!isPlainRecord(raw)) continue;
    const name = typeof raw['name'] === 'string' ? raw['name'].trim() : '';
    if (!name) continue;
    const fieldType =
      typeof raw['field_type'] === 'string'
        ? raw['field_type']
        : typeof raw['type'] === 'string'
          ? raw['type']
          : 'string';
    const nullable = typeof raw['nullable'] === 'boolean' ? raw['nullable'] : true;
    fields.push({
      name,
      fieldType,
      nullable,
      isPrimaryKey: primaryKey !== null && name === primaryKey,
      isCursorField: cursorField !== null && name === cursorField,
    });
  }
  if (fields.length === 0 && primaryKey) {
    fields.push({
      name: primaryKey,
      fieldType: 'string',
      nullable: false,
      isPrimaryKey: true,
      isCursorField: cursorField === primaryKey,
    });
  }
  return { primaryKey, cursorField, fields };
}

function formatScheduleLabel(entity: ConnectionEntityConfig): string {
  if (entity.syncMode === SyncMode.WEBHOOK) return 'Webhook (Push)';
  if (entity.syncMode === SyncMode.SCHEDULED) {
    const opt = SCHEDULE_OPTIONS.find((o) => o.value === entity.scheduleInterval);
    return opt ? opt.label : (entity.scheduleInterval ?? 'Scheduled');
  }
  return 'Manual';
}

export function EntityDetailPage({
  connectionId,
  entityId,
  onNavigate,
}: EntityDetailPageProps): React.JSX.Element {
  const detailQuery = useConnectionDetail(connectionId);
  const runsQuery = useEntityRuns(connectionId, entityId);
  const saveEntitiesMutation = useSaveConnectionEntities();
  const syncMutation = useTriggerEntitySync();
  const stopMutation = useStopEntitySync();
  const resetMutation = useResetEntityCheckpoint();
  const removeMutation = useRemoveConnectionEntity();

  const session = useOperatorSession();
  const opsToast = useOpsToast();
  const canOperate = canOperateCockpit(session.capabilities);
  const canAdmin = canExecuteReplay(session.capabilities);

  const conn = detailQuery.data?.connection;
  const entity = useMemo(
    () => detailQuery.data?.entities.find((item) => item.id === entityId) ?? null,
    [detailQuery.data?.entities, entityId],
  );
  const runs = runsQuery.data ?? [];

  const [dataSearch, setDataSearch] = useState('');
  const debouncedDataSearch = useDebouncedValue(dataSearch.trim(), 250);
  const [dataPagination, setDataPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize: DEFAULT_PAGE_SIZE,
  });

  const dataEntityKey = entity
    ? (canonicalEntityTypeToDataKey(entity.canonicalEntityType) ?? '')
    : '';
  const storageTier =
    entity?.canonicalEntityType === CanonicalSyncEntityType.INTERVAL_READINGS
      ? DataEntityStorageTier.LAKEHOUSE_PARQUET
      : DataEntityStorageTier.POSTGRES;

  const recordsQuery = useConnectionEntityRecords({
    connectionId,
    entityId,
    query: debouncedDataSearch || undefined,
    limit: dataPagination.pageSize,
    offset: dataPagination.pageIndex * dataPagination.pageSize,
  });

  const [unfilteredRecordsTotal, setUnfilteredRecordsTotal] = useState<number | null>(null);
  useEffect(() => {
    setUnfilteredRecordsTotal(null);
    setDataSearch('');
    setDataPagination({ pageIndex: 0, pageSize: DEFAULT_PAGE_SIZE });
  }, [connectionId, entityId]);
  const recordsQueryData = recordsQuery.data;
  useEffect(() => {
    if (!debouncedDataSearch && recordsQueryData) {
      setUnfilteredRecordsTotal(recordsQueryData.totalCount);
    }
  }, [debouncedDataSearch, recordsQueryData]);

  const [draftEnabled, setDraftEnabled] = useState(true);
  const [draftStrategy, setDraftStrategy] = useState<SyncStrategyValue>(SyncStrategy.INCREMENTAL);
  const [draftSyncFrom, setDraftSyncFrom] = useState<SyncFromWindowValue>(SyncFromWindow.ALL);
  const [draftSyncFromAtUtc, setDraftSyncFromAtUtc] = useState('');
  const [draftSyncMode, setDraftSyncMode] = useState<SyncModeValue>(SyncMode.MANUAL);
  const [draftInterval, setDraftInterval] = useState('15m');
  const [draftWebhookSecret, setDraftWebhookSecret] = useState('');

  const [resetDialogOpen, setResetDialogOpen] = useState(false);
  const [removeDialogOpen, setRemoveDialogOpen] = useState(false);
  const [removeErrorMessage, setRemoveErrorMessage] = useState<string | null>(null);

  useEffect(() => {
    if (!entity) return;
    setDraftEnabled(entity.isEnabled);
    setDraftStrategy(entity.syncStrategy);
    setDraftSyncFrom(entity.syncFrom);
    setDraftSyncFromAtUtc(entity.syncFromAtUtc ? entity.syncFromAtUtc.slice(0, 16) : '');
    setDraftSyncMode(entity.syncMode);
    setDraftInterval(entity.scheduleInterval ?? '15m');
    setDraftWebhookSecret(entity.webhookSecretRef ?? '');
  }, [entity]);

  const parsedSchema = useMemo(
    () => (entity ? parseEntitySchema(entity.entitySchema) : { primaryKey: null, cursorField: null, fields: [] }),
    [entity],
  );

  const latestRun = runs[0] ?? null;
  const hasActiveRun =
    latestRun?.status === SyncRunStatus.RUNNING || latestRun?.status === SyncRunStatus.QUEUED;
  const canStop =
    Boolean(entity) &&
    (hasActiveRun || entity?.syncMode === SyncMode.SCHEDULED);

  const settingsDirty = Boolean(
    entity &&
      (draftEnabled !== entity.isEnabled ||
        draftStrategy !== entity.syncStrategy ||
        draftSyncFrom !== entity.syncFrom ||
        (draftSyncFrom === SyncFromWindow.CUSTOM &&
          draftSyncFromAtUtc !== (entity.syncFromAtUtc ? entity.syncFromAtUtc.slice(0, 16) : '')) ||
        draftSyncMode !== entity.syncMode ||
        (draftSyncMode === SyncMode.SCHEDULED &&
          draftInterval !== (entity.scheduleInterval ?? '15m')) ||
        (draftSyncMode === SyncMode.WEBHOOK &&
          draftWebhookSecret.trim() !== (entity.webhookSecretRef ?? ''))),
  );

  const clearMutationErrors = (): void => {
    saveEntitiesMutation.reset();
    syncMutation.reset();
    stopMutation.reset();
    resetMutation.reset();
    removeMutation.reset();
  };

  const mutationProblem =
    (saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
      ? saveEntitiesMutation.data.error
      : null) ??
    (syncMutation.data && !syncMutation.data.ok ? syncMutation.data.error : null) ??
    (stopMutation.data && !stopMutation.data.ok ? stopMutation.data.error : null) ??
    (resetMutation.data && !resetMutation.data.ok ? resetMutation.data.error : null) ??
    (removeMutation.data && !removeMutation.data.ok ? removeMutation.data.error : null);

  const handleSyncNow = useCallback(
    async (strategyOverride?: SyncStrategyValue): Promise<void> => {
      if (!entity) return;
      const res = await syncMutation.mutateAsync({
        connectionId,
        entityId: entity.id,
        syncStrategy: strategyOverride,
      });
      if (res.ok) {
        void runsQuery.refetch();
        void recordsQuery.refetch();
      }
    },
    [connectionId, entity, recordsQuery, runsQuery, syncMutation],
  );

  const handleStopSync = useCallback(async (): Promise<void> => {
    if (!entity) return;
    const res = await stopMutation.mutateAsync({
      connectionId,
      entityId: entity.id,
      clearSchedule: true,
    });
    if (res.ok) {
      void runsQuery.refetch();
      void detailQuery.refetch();
    }
  }, [connectionId, detailQuery, entity, runsQuery, stopMutation]);

  const handleTogglePaused = async (): Promise<void> => {
    if (!entity) return;
    await saveEntitiesMutation.mutateAsync({
      connectionId,
      entities: [
        {
          sourceEntityName: entity.sourceEntityName,
          canonicalEntityType: entity.canonicalEntityType,
          isEnabled: !entity.isEnabled,
          syncMode: entity.syncMode,
          syncStrategy: entity.syncStrategy,
          syncFrom: entity.syncFrom,
          syncFromAtUtc: entity.syncFromAtUtc,
          scheduleInterval: entity.scheduleInterval,
          webhookSecretRef: entity.webhookSecretRef,
          entitySchema: entity.entitySchema,
        },
      ],
    });
  };

  const handleSaveSettings = async (event: React.FormEvent<HTMLFormElement>): Promise<void> => {
    event.preventDefault();
    if (!entity) return;
    if (draftSyncMode === SyncMode.WEBHOOK && !draftWebhookSecret.trim()) {
      opsToast.error('Enter a signing secret reference key for Webhook mode.');
      return;
    }
    let resolvedSyncFromAtUtc: string | null = null;
    if (draftSyncFrom === SyncFromWindow.CUSTOM) {
      const parsedMs = draftSyncFromAtUtc ? Date.parse(`${draftSyncFromAtUtc}:00Z`) : Number.NaN;
      if (!draftSyncFromAtUtc || Number.isNaN(parsedMs)) {
        opsToast.error('Select a valid UTC start date/time for Custom sync window.');
        return;
      }
      resolvedSyncFromAtUtc = new Date(parsedMs).toISOString();
    }
    const res = await saveEntitiesMutation.mutateAsync({
      connectionId,
      entities: [
        {
          sourceEntityName: entity.sourceEntityName,
          canonicalEntityType: entity.canonicalEntityType,
          isEnabled: draftEnabled,
          syncMode: draftSyncMode,
          syncStrategy: draftStrategy,
          syncFrom: draftSyncFrom,
          syncFromAtUtc: resolvedSyncFromAtUtc,
          scheduleInterval: draftSyncMode === SyncMode.SCHEDULED ? draftInterval : null,
          webhookSecretRef:
            draftSyncMode === SyncMode.WEBHOOK ? draftWebhookSecret.trim() : null,
          entitySchema: entity.entitySchema,
        },
      ],
    });
    if (res.ok) {
      void detailQuery.refetch();
    }
  };

  const handleConfirmReset = async ({ reason }: { readonly reason: string }): Promise<boolean> => {
    if (!entity) return false;
    const res = await resetMutation.mutateAsync({
      connectionId,
      entityId: entity.id,
      reason,
    });
    if (res.ok) {
      setResetDialogOpen(false);
      void detailQuery.refetch();
      return true;
    }
    return false;
  };

  const handleConfirmRemove = async (): Promise<void> => {
    if (!entity) return;
    setRemoveErrorMessage(null);
    const res = await removeMutation.mutateAsync({
      connectionId,
      entityId: entity.id,
    });
    if (res.ok) {
      setRemoveDialogOpen(false);
      onNavigate({ to: '/connections/$connectionId', connectionId, tab: 'entities' });
    } else {
      setRemoveErrorMessage(res.error.message || 'Failed to remove entity.');
    }
  };

  const schemaColumns = useMemo<ColumnDef<ParsedSchemaField>[]>(
    () => [
      {
        accessorKey: 'name',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Field" />,
        cell: ({ row }) => (
          <span className="font-mono text-sm font-medium text-foreground">
            {row.original.name}
          </span>
        ),
      },
      {
        accessorKey: 'fieldType',
        header: 'Type',
        cell: ({ row }) => (
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.fieldType}
          </Badge>
        ),
      },
      {
        accessorKey: 'nullable',
        header: 'Nullable',
        cell: ({ row }) => (
          <span className="text-sm text-muted-foreground">
            {row.original.nullable ? 'Yes' : 'No'}
          </span>
        ),
      },
      {
        id: 'keyRole',
        header: 'Key',
        cell: ({ row }) => (
          <div className="flex items-center gap-1.5">
            {row.original.isPrimaryKey ? (
              <StatusBadge label="Primary Key" tone={StatusTone.REPLAY} />
            ) : null}
            {row.original.isCursorField ? (
              <StatusBadge label="Cursor" tone={StatusTone.HEALTHY} />
            ) : null}
            {!row.original.isPrimaryKey && !row.original.isCursorField ? (
              <span className="text-xs text-muted-foreground">—</span>
            ) : null}
          </div>
        ),
      },
    ],
    [],
  );

  const runColumns = useMemo<ColumnDef<SyncRun>[]>(
    () => [
      {
        accessorKey: 'id',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Run ID" />,
        cell: ({ row }) => <CopyableCodeCell value={row.original.id} label="Run ID" />,
      },
      {
        accessorKey: 'triggerType',
        header: 'Trigger',
        cell: ({ row }) => (
          <Badge variant="outline" className="text-xs">
            {row.original.triggerType}
          </Badge>
        ),
      },
      {
        accessorKey: 'syncStrategy',
        header: 'Strategy',
        cell: ({ row }) => (
          <span className="text-sm text-foreground">
            {STRATEGY_LABELS[row.original.syncStrategy]}
          </span>
        ),
      },
      {
        accessorKey: 'status',
        header: 'Status',
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={syncRunTone(row.original.status)} />
        ),
      },
      {
        id: 'counts',
        header: 'Fetched / Synced / Failed',
        meta: { cellClassName: 'font-mono text-sm tabular-nums' },
        cell: ({ row }) => (
          <span>
            {row.original.recordsFetched.toLocaleString()} /{' '}
            {row.original.recordsSynced.toLocaleString()} /{' '}
            <span
              className={
                row.original.recordsFailed > 0
                  ? 'font-semibold text-status-critical-fg'
                  : 'text-muted-foreground'
              }
            >
              {row.original.recordsFailed.toLocaleString()}
            </span>
          </span>
        ),
      },
      {
        accessorKey: 'startedAtUtc',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Started" />,
        cell: ({ row }) => (
          <span
            title={formatUtcTimestamp(row.original.startedAtUtc)}
            className="text-xs text-muted-foreground"
          >
            {formatRelativeTime(row.original.startedAtUtc)}
          </span>
        ),
      },
      {
        id: 'runActions',
        header: () => <span className="sr-only">Actions</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => {
          const run = row.original;
          const isRunActive =
            run.status === SyncRunStatus.QUEUED || run.status === SyncRunStatus.RUNNING;
          if (!canOperate) return null;
          if (isRunActive) {
            return (
              <Button
                type="button"
                size="sm"
                variant="destructiveGhost"
                aria-label={`Stop sync run ${run.id}`}
                disabled={stopMutation.isPending}
                onClick={() => void handleStopSync()}
                className="gap-1.5"
              >
                <Square aria-hidden="true" className="h-3 w-3" />
                <span>Stop</span>
              </Button>
            );
          }
          if (run.status === SyncRunStatus.FAILED) {
            return (
              <Button
                type="button"
                size="sm"
                variant="outline"
                aria-label={`Retry sync run ${run.id}`}
                disabled={syncMutation.isPending || !entity?.isEnabled}
                onClick={() => void handleSyncNow(run.syncStrategy)}
                className="gap-1.5"
              >
                <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Retry</span>
              </Button>
            );
          }
          return null;
        },
      },
    ],
    [
      canOperate,
      entity?.isEnabled,
      handleStopSync,
      handleSyncNow,
      stopMutation.isPending,
      syncMutation.isPending,
    ],
  );

  if (detailQuery.isLoading) {
    return (
      <div className="space-y-4">
        <Skeleton className="h-12 rounded-xl" />
        <Skeleton className="h-24 rounded-xl" />
        <Skeleton className="h-64 rounded-xl" />
      </div>
    );
  }

  const recordRows = recordsQuery.data?.rows ?? [];
  const recordColumns = recordsQuery.data?.columns ?? [];
  const recordsTotal = recordsQuery.data?.totalCount ?? 0;
  const entityTotalCount = unfilteredRecordsTotal ?? entity?.totalRecordsSynced ?? recordsTotal;

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            {conn ? (
              <ConnectorIcon connectorType={conn.vendor} label={conn.name} size="sm" />
            ) : null}
            <span>{entity ? entity.sourceEntityName : `Entity ${entityId}`}</span>
            {entity ? (
              <Badge variant="outline" className="font-mono text-xs">
                {entity.canonicalEntityType}
              </Badge>
            ) : null}
          </span>
        }
        backButton={{
          label: conn ? `Back to ${conn.name}` : 'Back to Connection',
          onClick: () =>
            onNavigate({ to: '/connections/$connectionId', connectionId, tab: 'entities' }),
        }}
        actions={
          entity ? (
            <div className="flex flex-wrap items-center gap-2">
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={detailQuery.isFetching || recordsQuery.isFetching || runsQuery.isFetching}
                onClick={() => {
                  void detailQuery.refetch();
                  void recordsQuery.refetch();
                  void runsQuery.refetch();
                }}
                className="gap-1.5"
              >
                <RefreshCw
                  aria-hidden="true"
                  className={`h-3.5 w-3.5 ${
                    detailQuery.isFetching || recordsQuery.isFetching ? 'animate-spin' : ''
                  }`}
                />
                <span>Refresh</span>
              </Button>

              {canOperate ? (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={saveEntitiesMutation.isPending}
                  onClick={() => void handleTogglePaused()}
                  className="gap-1.5"
                >
                  {entity.isEnabled ? (
                    <>
                      <Pause aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>Pause</span>
                    </>
                  ) : (
                    <>
                      <Play aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>Resume</span>
                    </>
                  )}
                </Button>
              ) : null}

              {canOperate && canStop ? (
                <Button
                  type="button"
                  variant="destructiveGhost"
                  size="sm"
                  disabled={stopMutation.isPending}
                  onClick={() => void handleStopSync()}
                  className="gap-1.5"
                >
                  <Square aria-hidden="true" className="h-3 w-3" />
                  <span>Stop</span>
                </Button>
              ) : null}

              {canOperate ? (
                <Button
                  type="button"
                  size="sm"
                  disabled={syncMutation.isPending || !entity.isEnabled}
                  onClick={() => void handleSyncNow()}
                  className="gap-1.5"
                >
                  {syncMutation.isPending ? (
                    <Loader2 aria-hidden="true" className="h-3.5 w-3.5 animate-spin" />
                  ) : (
                    <Play aria-hidden="true" className="h-3.5 w-3.5 fill-current" />
                  )}
                  <span>Sync Now</span>
                </Button>
              ) : null}
            </div>
          ) : undefined
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem ?? mutationProblem}
        onRetry={() => {
          if (detailQuery.problem) {
            void detailQuery.refetch();
          } else {
            clearMutationErrors();
          }
        }}
      />

      {detailQuery.data && !entity ? (
        <div className="flex min-h-[220px] flex-col items-center justify-center rounded-2xl border border-dashed border-border bg-muted/15 p-8 text-center">
          <h3 className="text-sm font-semibold text-foreground">Entity Not Found</h3>
          <Button
            type="button"
            variant="outline"
            size="sm"
            className="mt-4"
            onClick={() =>
              onNavigate({ to: '/connections/$connectionId', connectionId, tab: 'entities' })
            }
          >
            Back to Connection
          </Button>
        </div>
      ) : entity ? (
        <>
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <StatCard
              title="Status & Strategy"
              value={entity.isEnabled ? STRATEGY_LABELS[entity.syncStrategy] : 'Paused'}
              subtitle={SYNC_FROM_LABELS[entity.syncFrom]}
              icon={<Layers aria-hidden="true" />}
              tone={
                !entity.isEnabled
                  ? 'default'
                  : latestRun?.status === SyncRunStatus.FAILED
                    ? 'critical'
                    : 'healthy'
              }
            />
            <StatCard
              title="Records Synced"
              value={formatInteger(entityTotalCount)}
              icon={<Database aria-hidden="true" />}
            />
            <StatCard
              title="Last Synced"
              value={entity.lastSyncedAtUtc ? formatRelativeTime(entity.lastSyncedAtUtc) : 'Never'}
              icon={<Clock aria-hidden="true" />}
            />
            <StatCard
              title="Schedule"
              value={formatScheduleLabel(entity)}
              icon={<History aria-hidden="true" />}
            />
          </div>

          <Tabs defaultValue="data">
            <TabsList variant="underline">
              <TabsTrigger value="data" variant="underline" className="gap-1.5">
                <Database aria-hidden="true" className="h-4 w-4" />
                <span>Data ({formatInteger(entityTotalCount)})</span>
              </TabsTrigger>
              <TabsTrigger value="schema" variant="underline" className="gap-1.5">
                <Table2 aria-hidden="true" className="h-4 w-4" />
                <span>Schema ({parsedSchema.fields.length})</span>
              </TabsTrigger>
              <TabsTrigger value="runs" variant="underline" className="gap-1.5">
                <History aria-hidden="true" className="h-4 w-4" />
                <span>Sync Runs ({runs.length})</span>
              </TabsTrigger>
              <TabsTrigger value="settings" variant="underline" className="gap-1.5">
                <Settings2 aria-hidden="true" className="h-4 w-4" />
                <span>Settings & Watermark</span>
              </TabsTrigger>
            </TabsList>

            <TabsContent value="data" className="mt-5 space-y-4">
              <ApiProblemBanner
                problem={recordsQuery.problem}
                onRetry={() => void recordsQuery.refetch()}
              />
              <EntityRecordsGrid
                entityKey={recordsQuery.data?.entityKey ?? dataEntityKey}
                entityLabel={entity.sourceEntityName}
                primaryKey={
                  recordColumns.find((col) => col.primary)?.key ?? parsedSchema.primaryKey ?? 'id'
                }
                storageTier={storageTier}
                columns={recordColumns}
                piiMasked={Boolean(recordsQuery.data?.piiMasked)}
                rows={recordRows}
                totalCount={recordsTotal}
                isLoading={recordsQuery.isLoading}
                pagination={dataPagination}
                onPaginationChange={setDataPagination}
                searchValue={dataSearch}
                onSearchChange={setDataSearch}
                filterResetKey={`${connectionId}|${entity.id}|${debouncedDataSearch}`}
                ariaLabel={`${entity.sourceEntityName} records`}
                onNavigate={onNavigate}
                onRecordSelect={(recordId) =>
                  onNavigate({
                    to: '/connections/$connectionId/entities/$entityId/records/$recordId',
                    connectionId,
                    entityId,
                    recordId,
                  })
                }
              />
            </TabsContent>

            <TabsContent value="schema" className="mt-5 space-y-5">
              <FormSection title="Schema Overview">
                <ReadOnlyFieldGrid
                  items={[
                    {
                      key: 'primaryKey',
                      label: 'Primary Key',
                      value: (
                        <span className="font-mono text-sm">
                          {parsedSchema.primaryKey ?? 'Not specified'}
                        </span>
                      ),
                    },
                    {
                      key: 'cursorField',
                      label: 'Cursor Field',
                      value: (
                        <span className="font-mono text-sm">
                          {parsedSchema.cursorField ?? 'Not specified'}
                        </span>
                      ),
                    },
                    {
                      key: 'canonicalType',
                      label: 'Canonical Type',
                      value: <span className="font-mono text-sm">{entity.canonicalEntityType}</span>,
                    },
                    {
                      key: 'fieldCount',
                      label: 'Schema Fields',
                      value: <span className="font-mono text-sm">{parsedSchema.fields.length}</span>,
                    },
                  ]}
                />
              </FormSection>

              <DataTable
                variant="grid"
                density="compact"
                maxHeight="none"
                columns={schemaColumns}
                data={parsedSchema.fields}
                getRowId={(f) => f.name}
                ariaLabel={`${entity.sourceEntityName} schema fields`}
                emptyIcon={<Table2 aria-hidden="true" className="h-6 w-6" />}
                emptyTitle="No schema fields discovered yet"
              />
            </TabsContent>

            <TabsContent value="runs" className="mt-5 space-y-4">
              <ApiProblemBanner
                problem={runsQuery.problem}
                onRetry={() => void runsQuery.refetch()}
              />
              <DataTable
                variant="grid"
                density="compact"
                columns={runColumns}
                data={runs}
                getRowId={(r) => r.id}
                ariaLabel={`${entity.sourceEntityName} sync runs`}
                isLoading={runsQuery.isLoading}
                onRowClick={(run) => {
                  if (run.temporalWorkflowId) {
                    onNavigate({
                      to: '/workflows/$workflowId',
                      workflowId: run.temporalWorkflowId,
                    });
                  }
                }}
                emptyIcon={<History aria-hidden="true" className="h-6 w-6" />}
                emptyTitle="No sync runs yet"
              />
            </TabsContent>

            <TabsContent value="settings" className="mt-5 space-y-6">
              <form onSubmit={(e) => void handleSaveSettings(e)} className="space-y-6">
                <FormSection
                  title="Sync Configuration"
                  footer={
                    canOperate ? (
                      <Button
                        type="submit"
                        size="sm"
                        disabled={!settingsDirty || saveEntitiesMutation.isPending}
                      >
                        {saveEntitiesMutation.isPending ? 'Saving...' : 'Save Settings'}
                      </Button>
                    ) : undefined
                  }
                >
                  <FormGrid>
                    <FormRow label="Sync Strategy" htmlFor="entity-strategy">
                      <Select
                        value={draftStrategy}
                        disabled={!canOperate || saveEntitiesMutation.isPending}
                        onValueChange={(v) => {
                          const next = Object.values(SyncStrategy).find((item) => item === v);
                          if (next) setDraftStrategy(next);
                        }}
                      >
                        <SelectTrigger id="entity-strategy">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value={SyncStrategy.INCREMENTAL}>Incremental</SelectItem>
                          <SelectItem value={SyncStrategy.FULL_REFRESH}>Full Refresh</SelectItem>
                        </SelectContent>
                      </Select>
                    </FormRow>

                    <FormRow label="Sync From" htmlFor="entity-sync-from">
                      <Select
                        value={draftSyncFrom}
                        disabled={!canOperate || saveEntitiesMutation.isPending}
                        onValueChange={(v) => {
                          const next = Object.values(SyncFromWindow).find((item) => item === v);
                          if (next) setDraftSyncFrom(next);
                        }}
                      >
                        <SelectTrigger id="entity-sync-from">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value={SyncFromWindow.ALL}>All Time</SelectItem>
                          <SelectItem value={SyncFromWindow.LAST_30D}>Last 30 Days</SelectItem>
                          <SelectItem value={SyncFromWindow.LAST_7D}>Last 7 Days</SelectItem>
                          <SelectItem value={SyncFromWindow.LAST_24H}>Last 24 Hours</SelectItem>
                          <SelectItem value={SyncFromWindow.CUSTOM}>Custom</SelectItem>
                        </SelectContent>
                      </Select>
                    </FormRow>

                    {draftSyncFrom === SyncFromWindow.CUSTOM ? (
                      <FormRow label="Sync From (UTC)" htmlFor="entity-sync-from-utc" required>
                        <Input
                          id="entity-sync-from-utc"
                          type="datetime-local"
                          value={draftSyncFromAtUtc}
                          disabled={!canOperate || saveEntitiesMutation.isPending}
                          onChange={(e) => setDraftSyncFromAtUtc(e.target.value)}
                          className="font-mono"
                          required
                        />
                      </FormRow>
                    ) : null}

                    <FormRow label="Schedule Mode" htmlFor="entity-sync-mode">
                      <Select
                        value={draftSyncMode}
                        disabled={!canOperate || saveEntitiesMutation.isPending}
                        onValueChange={(v) => {
                          const next = Object.values(SyncMode).find((item) => item === v);
                          if (next) setDraftSyncMode(next);
                        }}
                      >
                        <SelectTrigger id="entity-sync-mode">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value={SyncMode.MANUAL}>Manual</SelectItem>
                          <SelectItem value={SyncMode.SCHEDULED}>Scheduled</SelectItem>
                          <SelectItem value={SyncMode.WEBHOOK}>Webhook (Push)</SelectItem>
                        </SelectContent>
                      </Select>
                    </FormRow>

                    {draftSyncMode === SyncMode.SCHEDULED ? (
                      <FormRow label="Cadence" htmlFor="entity-cadence">
                        <Select
                          value={draftInterval}
                          disabled={!canOperate || saveEntitiesMutation.isPending}
                          onValueChange={setDraftInterval}
                        >
                          <SelectTrigger id="entity-cadence">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            {SCHEDULE_OPTIONS.map((opt) => (
                              <SelectItem key={opt.value} value={opt.value}>
                                {opt.label}
                              </SelectItem>
                            ))}
                          </SelectContent>
                        </Select>
                      </FormRow>
                    ) : null}

                    {draftSyncMode === SyncMode.WEBHOOK ? (
                      <FormRow label="Webhook Signing Secret Key" htmlFor="entity-webhook-secret">
                        <Input
                          id="entity-webhook-secret"
                          value={draftWebhookSecret}
                          disabled={!canOperate || saveEntitiesMutation.isPending}
                          onChange={(e) => setDraftWebhookSecret(e.target.value)}
                          placeholder="sap_isu_webhook_hmac"
                          className="font-mono"
                        />
                      </FormRow>
                    ) : null}

                    <div className="flex items-center gap-3 pt-2">
                      <Switch
                        id="entity-enabled-switch"
                        checked={draftEnabled}
                        disabled={!canOperate || saveEntitiesMutation.isPending}
                        onCheckedChange={(checked) => setDraftEnabled(Boolean(checked))}
                      />
                      <Label htmlFor="entity-enabled-switch" className="cursor-pointer text-sm">
                        Entity sync enabled
                      </Label>
                    </div>
                  </FormGrid>
                </FormSection>
              </form>

              <FormSection title="Sync Watermark">
                <ReadOnlyFieldGrid
                  items={[
                    {
                      key: 'cursor',
                      label: 'Checkpoint Cursor',
                      value: (
                        <span className="font-mono text-sm">
                          {entity.checkpointCursor ?? 'None'}
                        </span>
                      ),
                    },
                    {
                      key: 'lastSynced',
                      label: 'Last Synced',
                      value: (
                        <span className="text-sm">
                          {entity.lastSyncedAtUtc
                            ? formatUtcTimestamp(entity.lastSyncedAtUtc)
                            : 'Never'}
                        </span>
                      ),
                    },
                    {
                      key: 'records',
                      label: 'Total Records Synced',
                      value: (
                        <span className="font-mono text-sm tabular-nums">
                          {formatInteger(entity.totalRecordsSynced)}
                        </span>
                      ),
                    },
                    ...(entity.syncMode === SyncMode.WEBHOOK
                      ? [
                          {
                            key: 'webhookUrl',
                            label: 'Webhook Endpoint',
                            value: (
                              <CopyableCodeCell value={entity.webhookUrl} label="Webhook URL" />
                            ),
                          },
                        ]
                      : []),
                  ]}
                />
              </FormSection>

              {canOperate ? (
                <FormSection title="Maintenance Actions">
                  <div className="flex flex-wrap items-center gap-3">
                    <Button
                      type="button"
                      variant="outline"
                      size="sm"
                      disabled={syncMutation.isPending || !entity.isEnabled}
                      onClick={() => void handleSyncNow(SyncStrategy.FULL_REFRESH)}
                      className="gap-1.5"
                    >
                      <RefreshCw aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>Run Full Refresh</span>
                    </Button>

                    {canAdmin ? (
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        disabled={resetMutation.isPending}
                        onClick={() => setResetDialogOpen(true)}
                        className="gap-1.5"
                      >
                        <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                        <span>Reset Checkpoint</span>
                      </Button>
                    ) : null}

                    <Button
                      type="button"
                      variant="destructiveGhost"
                      size="sm"
                      disabled={removeMutation.isPending}
                      onClick={() => {
                        setRemoveErrorMessage(null);
                        setRemoveDialogOpen(true);
                      }}
                      className="gap-1.5"
                    >
                      <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>Remove Entity</span>
                    </Button>
                  </div>
                </FormSection>
              ) : null}
            </TabsContent>
          </Tabs>
        </>
      ) : null}

      <AuditedActionDialog
        open={resetDialogOpen}
        onOpenChange={setResetDialogOpen}
        title="Reset Sync Checkpoint"
        description={`Clear the incremental checkpoint for ${entity?.sourceEntityName ?? ''}. The next sync will fetch from the beginning.`}
        targetLabel="Entity"
        targetId={entity?.id ?? ''}
        confirmLabel="Reset Checkpoint"
        confirmVariant="destructive"
        isPending={resetMutation.isPending}
        problem={resetMutation.data && !resetMutation.data.ok ? resetMutation.data.error : null}
        onConfirm={handleConfirmReset}
      />

      <ConfirmActionDialog
        open={removeDialogOpen}
        onOpenChange={(open) => {
          if (!open) {
            setRemoveErrorMessage(null);
            setRemoveDialogOpen(false);
          }
        }}
        title="Remove Entity"
        description={
          <>
            Remove{' '}
            <span className="font-semibold text-foreground">{entity?.sourceEntityName}</span> from
            this connection? Historical synced records remain preserved.
          </>
        }
        confirmLabel="Remove Entity"
        pendingLabel="Removing..."
        isPending={removeMutation.isPending}
        errorMessage={removeErrorMessage}
        onConfirm={() => void handleConfirmRemove()}
      />
    </div>
  );
}
