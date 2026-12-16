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
  formatLocalTimestamp,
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
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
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
  formatScheduleBadge,
  parseScheduleToDraft,
  ReadOnlyFieldGrid,
  type ScheduleDraft,
  serializeScheduleDraft,
  SyncSchedulePicker,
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
const ENTITY_RUNS_PAGE_CAP = 50;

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
  if (entity.syncMode === SyncMode.WEBHOOK) return 'Real-Time Webhook';
  if (entity.syncMode === SyncMode.SCHEDULED) {
    return entity.scheduleInterval
      ? `Scheduled (${formatScheduleBadge(entity.scheduleInterval)})`
      : 'Scheduled Pull';
  }
  return 'Manual';
}

function hasCompletedInitialLoad(entity: ConnectionEntityConfig): boolean {
  return Boolean(entity.lastSyncedAtUtc || entity.checkpointCursor);
}

function formatRunDuration(startedAtUtc: string, completedAtUtc: string | null): string {
  if (!completedAtUtc) return 'In progress';
  const startMs = Date.parse(startedAtUtc);
  const endMs = Date.parse(completedAtUtc);
  if (Number.isNaN(startMs) || Number.isNaN(endMs) || endMs < startMs) return '—';
  const totalSeconds = (endMs - startMs) / 1000;
  if (totalSeconds < 60) return `${totalSeconds.toFixed(1)}s`;
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = Math.round(totalSeconds % 60);
  return `${minutes}m ${seconds}s`;
}

export function EntityDetailPage({
  connectionId,
  entityId,
  onNavigate,
}: EntityDetailPageProps): React.JSX.Element {
  const detailQuery = useConnectionDetail(connectionId);
  const conn = detailQuery.data?.connection;
  const entity = useMemo(
    () => detailQuery.data?.entities.find((item) => item.id === entityId) ?? null,
    [detailQuery.data?.entities, entityId],
  );
  const runsQuery = useEntityRuns(connectionId, entityId, {
    watchSchedule: Boolean(entity?.isEnabled && entity.syncMode === SyncMode.SCHEDULED),
  });
  const saveEntitiesMutation = useSaveConnectionEntities();
  const syncMutation = useTriggerEntitySync();
  const stopMutation = useStopEntitySync();
  const resetMutation = useResetEntityCheckpoint();
  const removeMutation = useRemoveConnectionEntity();

  const session = useOperatorSession();
  const opsToast = useOpsToast();
  const canOperate = canOperateCockpit(session.capabilities);
  const canAdmin = canExecuteReplay(session.capabilities);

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
  const [draftSchedule, setDraftSchedule] = useState<ScheduleDraft>(() =>
    parseScheduleToDraft('15m'),
  );
  const [draftScheduleError, setDraftScheduleError] = useState<string | null>(null);
  const [isSettingsDraftDirty, setIsSettingsDraftDirty] = useState(false);
  const hydratedEntityIdRef = useRef<string | null>(null);
  const hydratedEntityVersionRef = useRef<string | null>(null);

  const [resetDialogOpen, setResetDialogOpen] = useState(false);
  const [removeDialogOpen, setRemoveDialogOpen] = useState(false);
  const [removeErrorMessage, setRemoveErrorMessage] = useState<string | null>(null);

  const entitySettingsVersion = entity
    ? `${entity.id}|${entity.isEnabled}|${entity.syncStrategy}|${entity.syncFrom}|${entity.syncFromAtUtc ?? ''}|${entity.syncMode}|${entity.scheduleInterval ?? ''}`
    : null;

  useEffect(() => {
    if (!entity || !entitySettingsVersion) return;
    const isDifferentEntity = hydratedEntityIdRef.current !== entity.id;
    if (
      !isDifferentEntity &&
      (isSettingsDraftDirty || hydratedEntityVersionRef.current === entitySettingsVersion)
    ) {
      return;
    }
    hydratedEntityIdRef.current = entity.id;
    hydratedEntityVersionRef.current = entitySettingsVersion;
    setDraftEnabled(entity.isEnabled);
    setDraftStrategy(entity.syncStrategy);
    setDraftSyncFrom(entity.syncFrom);
    setDraftSyncFromAtUtc(entity.syncFromAtUtc ? entity.syncFromAtUtc.slice(0, 16) : '');
    setDraftSyncMode(entity.syncMode);
    setDraftSchedule(parseScheduleToDraft(entity.scheduleInterval));
    setDraftScheduleError(null);
    if (isDifferentEntity) {
      setIsSettingsDraftDirty(false);
    }
  }, [entity, entitySettingsVersion, isSettingsDraftDirty]);

  const parsedSchema = useMemo(
    () => (entity ? parseEntitySchema(entity.entitySchema) : { primaryKey: null, cursorField: null, fields: [] }),
    [entity],
  );

  const detailRefetch = detailQuery.refetch;
  const recordsRefetch = recordsQuery.refetch;
  const runsRefetch = runsQuery.refetch;
  const syncMutateAsync = syncMutation.mutateAsync;
  const stopMutateAsync = stopMutation.mutateAsync;

  const latestRun = runs[0] ?? null;
  const hasActiveRun =
    latestRun?.status === SyncRunStatus.RUNNING || latestRun?.status === SyncRunStatus.QUEUED;
  const wasActiveRunRef = useRef(false);
  useEffect(() => {
    wasActiveRunRef.current = false;
  }, [connectionId, entityId]);
  useEffect(() => {
    if (wasActiveRunRef.current && !hasActiveRun) {
      void detailRefetch();
      void recordsRefetch();
    }
    wasActiveRunRef.current = hasActiveRun;
  }, [detailRefetch, hasActiveRun, recordsRefetch]);

  const { initialSyncRun, initialSyncArchived, ongoingSyncRuns } = useMemo(() => {
    if (runs.length === 0) {
      return {
        initialSyncRun: null,
        initialSyncArchived: false,
        ongoingSyncRuns: [] as readonly SyncRun[],
      };
    }
    const initialCompleted = Boolean(entity && hasCompletedInitialLoad(entity));
    if (runs.length >= ENTITY_RUNS_PAGE_CAP && initialCompleted) {
      return {
        initialSyncRun: null,
        initialSyncArchived: true,
        ongoingSyncRuns: runs,
      };
    }
    return {
      initialSyncRun: runs[runs.length - 1] ?? null,
      initialSyncArchived: false,
      ongoingSyncRuns: runs.slice(0, -1),
    };
  }, [entity, runs]);

  const canStop =
    Boolean(entity) &&
    (hasActiveRun || entity?.syncMode === SyncMode.SCHEDULED);

  const serializedSchedule = useMemo(() => serializeScheduleDraft(draftSchedule), [draftSchedule]);

  const settingsDirty = Boolean(
    entity &&
      (draftEnabled !== entity.isEnabled ||
        draftStrategy !== entity.syncStrategy ||
        draftSyncFrom !== entity.syncFrom ||
        (draftSyncFrom === SyncFromWindow.CUSTOM &&
          draftSyncFromAtUtc !== (entity.syncFromAtUtc ? entity.syncFromAtUtc.slice(0, 16) : '')) ||
        draftSyncMode !== entity.syncMode ||
        (draftSyncMode === SyncMode.SCHEDULED &&
          (!serializedSchedule.ok ||
            serializedSchedule.value !== (entity.scheduleInterval ?? '15m')))),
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
      const res = await syncMutateAsync({
        connectionId,
        entityId: entity.id,
        syncStrategy: strategyOverride,
      });
      if (res.ok) {
        void runsRefetch();
        void recordsRefetch();
      }
    },
    [connectionId, entity, recordsRefetch, runsRefetch, syncMutateAsync],
  );

  const handleStopSync = useCallback(async (): Promise<void> => {
    if (!entity) return;
    const res = await stopMutateAsync({
      connectionId,
      entityId: entity.id,
      clearSchedule: true,
    });
    if (res.ok) {
      void runsRefetch();
      void detailRefetch();
    }
  }, [connectionId, detailRefetch, entity, runsRefetch, stopMutateAsync]);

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
          entitySchema: entity.entitySchema,
        },
      ],
    });
  };

  const handleSaveSettings = async (event: React.FormEvent<HTMLFormElement>): Promise<void> => {
    event.preventDefault();
    if (!entity) return;
    let resolvedScheduleInterval: string | null = null;
    if (draftSyncMode === SyncMode.SCHEDULED) {
      const parsed = serializeScheduleDraft(draftSchedule);
      if (!parsed.ok) {
        setDraftScheduleError(parsed.error);
        opsToast.error(parsed.error);
        return;
      }
      resolvedScheduleInterval = parsed.value;
    }
    setDraftScheduleError(null);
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
          scheduleInterval: resolvedScheduleInterval,
          entitySchema: entity.entitySchema,
        },
      ],
    });
    if (res.ok) {
      hydratedEntityVersionRef.current = null;
      setIsSettingsDraftDirty(false);
      void detailRefetch();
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
          <div title={formatUtcTimestamp(row.original.startedAtUtc)} className="flex flex-col">
            <span className="font-mono text-xs tabular-nums text-foreground">
              {formatLocalTimestamp(row.original.startedAtUtc)}
            </span>
            <span className="text-[11px] text-muted-foreground">
              {formatRelativeTime(row.original.startedAtUtc)}
            </span>
          </div>
        ),
      },
      {
        id: 'duration',
        header: 'Duration',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums text-muted-foreground">
            {formatRunDuration(row.original.startedAtUtc, row.original.completedAtUtc)}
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
        <Skeleton className="h-12 rounded-lg" />
        <Skeleton className="h-24 rounded-lg" />
        <Skeleton className="h-64 rounded-lg" />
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
                  variant={
                    !hasCompletedInitialLoad(entity) || entity.syncMode === SyncMode.MANUAL
                      ? 'default'
                      : 'outline'
                  }
                  size="sm"
                  disabled={syncMutation.isPending || hasActiveRun || !entity.isEnabled}
                  onClick={() => void handleSyncNow()}
                  className="gap-1.5"
                >
                  {syncMutation.isPending || hasActiveRun ? (
                    <Loader2 aria-hidden="true" className="h-3.5 w-3.5 animate-spin" />
                  ) : (
                    <Play aria-hidden="true" className="h-3.5 w-3.5" />
                  )}
                  <span>
                    {hasActiveRun
                      ? 'Syncing'
                      : !hasCompletedInitialLoad(entity)
                        ? 'Initial Sync'
                        : entity.syncMode === SyncMode.MANUAL
                          ? 'Sync Now'
                          : 'Run Catch-Up'}
                  </span>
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
        <div className="flex min-h-[220px] flex-col items-center justify-center rounded-lg border border-dashed border-border bg-muted/15 p-8 text-center">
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
              title="Initial Load"
              value={
                !entity.isEnabled
                  ? 'Paused'
                  : hasCompletedInitialLoad(entity)
                    ? 'Loaded'
                    : 'Not Synced'
              }
              subtitle={SYNC_FROM_LABELS[entity.syncFrom]}
              icon={<Layers aria-hidden="true" />}
              tone={
                !entity.isEnabled
                  ? 'default'
                  : latestRun?.status === SyncRunStatus.FAILED
                    ? 'critical'
                    : hasCompletedInitialLoad(entity)
                      ? 'healthy'
                      : 'default'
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
              subtitle={
                entity.lastSyncedAtUtc ? formatLocalTimestamp(entity.lastSyncedAtUtc) : undefined
              }
              icon={<Clock aria-hidden="true" />}
            />
            <StatCard
              title="Ongoing Sync"
              value={formatScheduleLabel(entity)}
              icon={<History aria-hidden="true" />}
            />
          </div>

          <Tabs key={entityId} defaultValue="data">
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

            <TabsContent value="runs" className="mt-5 space-y-6">
              <ApiProblemBanner
                problem={runsQuery.problem}
                onRetry={() => void runsQuery.refetch()}
              />

              {/* Section 1: One-Time Initial Sync Baseline */}
              <FormSection
                title="1. Initial Sync (Historical Backfill)"
                description="One-time historical baseline load before ongoing incremental or webhook syncs begin."
                actions={
                  initialSyncRun ? (
                    <div className="flex items-center gap-2">
                      <StatusBadge
                        label={initialSyncRun.status}
                        tone={syncRunTone(initialSyncRun.status)}
                      />
                      {initialSyncRun.temporalWorkflowId ? (
                        <Button
                          type="button"
                          variant="outline"
                          size="sm"
                          onClick={() => {
                            const wfId = initialSyncRun.temporalWorkflowId;
                            if (wfId) {
                              onNavigate({
                                to: '/workflows/$workflowId',
                                workflowId: wfId,
                              });
                            }
                          }}
                        >
                          View Workflow
                        </Button>
                      ) : null}
                    </div>
                  ) : initialSyncArchived ? (
                    <StatusBadge label="COMPLETED" tone={StatusTone.HEALTHY} />
                  ) : (
                    <StatusBadge label="NOT SYNCED" tone={StatusTone.NEUTRAL} />
                  )
                }
              >
                {initialSyncRun ? (
                  <ReadOnlyFieldGrid
                    items={[
                      {
                        key: 'initialRunId',
                        label: 'Run ID',
                        value: <CopyableCodeCell value={initialSyncRun.id} label="Run ID" />,
                      },
                      {
                        key: 'initialWindow',
                        label: 'Backfill Window',
                        value: (
                          <span className="text-sm font-medium text-foreground">
                            {entity.syncFrom === SyncFromWindow.CUSTOM && entity.syncFromAtUtc
                              ? `Since ${formatLocalTimestamp(entity.syncFromAtUtc)}`
                              : SYNC_FROM_LABELS[entity.syncFrom]}
                          </span>
                        ),
                      },
                      {
                        key: 'initialCounts',
                        label: 'Fetched / Synced / Failed',
                        value: (
                          <span className="font-mono text-sm tabular-nums text-foreground">
                            {initialSyncRun.recordsFetched.toLocaleString()} /{' '}
                            {initialSyncRun.recordsSynced.toLocaleString()} /{' '}
                            <span
                              className={
                                initialSyncRun.recordsFailed > 0
                                  ? 'font-semibold text-status-critical-fg'
                                  : 'text-muted-foreground'
                              }
                            >
                              {initialSyncRun.recordsFailed.toLocaleString()}
                            </span>
                          </span>
                        ),
                      },
                      {
                        key: 'initialTiming',
                        label: 'Started & Duration',
                        value: (
                          <div
                            title={formatUtcTimestamp(initialSyncRun.startedAtUtc)}
                            className="flex flex-col"
                          >
                            <span className="font-mono text-xs tabular-nums text-foreground">
                              {formatLocalTimestamp(initialSyncRun.startedAtUtc)}
                            </span>
                            <span className="text-xs text-muted-foreground">
                              {formatRelativeTime(initialSyncRun.startedAtUtc)} · Duration{' '}
                              {formatRunDuration(
                                initialSyncRun.startedAtUtc,
                                initialSyncRun.completedAtUtc,
                              )}
                            </span>
                          </div>
                        ),
                      },
                    ]}
                  />
                ) : initialSyncArchived ? (
                  <p className="text-sm text-muted-foreground">
                    Initial backfill completed earlier (showing the {ENTITY_RUNS_PAGE_CAP} most
                    recent ongoing sync runs below).
                  </p>
                ) : (
                  <p className="text-sm text-muted-foreground">
                    Initial backfill has not been run yet. Click{' '}
                    <span className="font-medium text-foreground">Initial Sync</span> above to pull
                    the historical baseline.
                  </p>
                )}
              </FormSection>

              {/* Section 2: Ongoing Sync History (Every Interval / Webhook Run) */}
              <section aria-labelledby="ongoing-runs-heading" className="space-y-2.5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div>
                    <div className="flex items-center gap-2">
                      <h3
                        id="ongoing-runs-heading"
                        className="text-sm font-semibold text-foreground"
                      >
                        2. Ongoing Sync Runs
                      </h3>
                      <Badge variant="outline" className="font-mono text-xs tabular-nums">
                        {ongoingSyncRuns.length}
                      </Badge>
                    </div>
                    <p className="mt-0.5 text-xs text-muted-foreground">
                      Every scheduled interval pull, real-time webhook delivery, and manual
                      incremental sync executed after the initial backfill.
                    </p>
                  </div>
                  <Badge variant="outline" className="text-xs">
                    Mode: {formatScheduleLabel(entity)}
                  </Badge>
                </div>

                <DataTable
                  variant="grid"
                  density="compact"
                  columns={runColumns}
                  data={ongoingSyncRuns}
                  getRowId={(r) => r.id}
                  ariaLabel={`${entity.sourceEntityName} ongoing sync runs`}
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
                  emptyTitle="No ongoing sync runs yet"
                  emptyDescription={
                    entity.syncMode === SyncMode.MANUAL
                      ? 'Configure a Scheduled Pull or Real-Time Webhook in Settings, or click Sync Now to run an incremental update.'
                      : `Ongoing sync is active (${formatScheduleLabel(entity)}). Each interval or webhook delivery will appear here.`
                  }
                />
              </section>
            </TabsContent>

            <TabsContent value="settings" className="mt-5 space-y-6">
              <form onSubmit={(e) => void handleSaveSettings(e)} className="space-y-6">
                <FormSection
                  title="1. Initial Load (Historical Backfill)"
                  description={
                    hasCompletedInitialLoad(entity)
                      ? 'Initial backfill is complete. Ongoing pulls continue from the saved checkpoint cursor; use Reset & Re-backfill below to re-run from a new start date.'
                      : 'Choose how much historical data to pull on the first sync.'
                  }
                >
                  <FormGrid>
                    <FormRow label="Initial Load Window" htmlFor="entity-sync-from">
                      <Select
                        value={draftSyncFrom}
                        disabled={
                          !canOperate ||
                          saveEntitiesMutation.isPending ||
                          hasCompletedInitialLoad(entity)
                        }
                        onValueChange={(v) => {
                          const next = Object.values(SyncFromWindow).find((item) => item === v);
                          if (next) {
                            setDraftSyncFrom(next);
                            setIsSettingsDraftDirty(true);
                          }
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
                          <SelectItem value={SyncFromWindow.CUSTOM}>Custom Date</SelectItem>
                        </SelectContent>
                      </Select>
                    </FormRow>

                    {draftSyncFrom === SyncFromWindow.CUSTOM ? (
                      <FormRow label="Backfill Start (UTC)" htmlFor="entity-sync-from-utc" required>
                        <Input
                          id="entity-sync-from-utc"
                          type="datetime-local"
                          value={draftSyncFromAtUtc}
                          disabled={
                            !canOperate ||
                            saveEntitiesMutation.isPending ||
                            hasCompletedInitialLoad(entity)
                          }
                          onChange={(e) => {
                            setDraftSyncFromAtUtc(e.target.value);
                            setIsSettingsDraftDirty(true);
                          }}
                          className="font-mono"
                          required
                        />
                      </FormRow>
                    ) : null}
                  </FormGrid>
                </FormSection>

                <FormSection
                  title="2. Ongoing Sync (New Data)"
                  description="Choose how new or updated records arrive after the initial load."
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
                    <FormRow label="Delivery Mode" htmlFor="entity-sync-mode">
                      <Select
                        value={draftSyncMode}
                        disabled={!canOperate || saveEntitiesMutation.isPending}
                        onValueChange={(v) => {
                          const next = Object.values(SyncMode).find((item) => item === v);
                          if (next) {
                            setDraftSyncMode(next);
                            if (next !== SyncMode.WEBHOOK) {
                              setDraftStrategy(SyncStrategy.INCREMENTAL);
                            }
                            setIsSettingsDraftDirty(true);
                          }
                        }}
                      >
                        <SelectTrigger id="entity-sync-mode">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value={SyncMode.MANUAL}>Manual (On-Demand)</SelectItem>
                          <SelectItem value={SyncMode.SCHEDULED}>Scheduled Pull</SelectItem>
                          <SelectItem value={SyncMode.WEBHOOK}>
                            Real-Time Webhook (Push)
                          </SelectItem>
                        </SelectContent>
                      </Select>
                    </FormRow>

                    {draftSyncMode === SyncMode.SCHEDULED ? (
                      <>
                        <FormRow label="Pull Schedule" span={2}>
                          <SyncSchedulePicker
                            idPrefix="entity-settings-schedule"
                            draft={draftSchedule}
                            disabled={!canOperate || saveEntitiesMutation.isPending}
                            error={draftScheduleError}
                            onChange={(next) => {
                              setDraftSchedule(next);
                              setDraftScheduleError(null);
                              setIsSettingsDraftDirty(true);
                            }}
                          />
                        </FormRow>

                        <FormRow
                          label="Pull Mode"
                          htmlFor="entity-strategy"
                          description="Use Incremental (default). Only select Full Refresh if the upstream system has no cursor or updated_at timestamp."
                        >
                          <Select
                            value={draftStrategy}
                            disabled={!canOperate || saveEntitiesMutation.isPending}
                            onValueChange={(v) => {
                              const next = Object.values(SyncStrategy).find((item) => item === v);
                              if (next) {
                                setDraftStrategy(next);
                                setIsSettingsDraftDirty(true);
                              }
                            }}
                          >
                            <SelectTrigger id="entity-strategy">
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                              <SelectItem value={SyncStrategy.INCREMENTAL}>
                                Incremental (Cursor)
                              </SelectItem>
                              <SelectItem value={SyncStrategy.FULL_REFRESH}>
                                Full Refresh (Legacy)
                              </SelectItem>
                            </SelectContent>
                          </Select>
                        </FormRow>
                      </>
                    ) : null}

                    {draftSyncMode === SyncMode.WEBHOOK ? (
                      <p className="text-xs text-muted-foreground sm:col-span-2">
                        Webhook pushes are verified and routed via your Unified Inbound Webhook
                        Endpoint (<code className="font-mono">/api/v1/ingress/&lt;slug&gt;</code>).
                      </p>
                    ) : null}

                    <div className="flex items-center gap-3 pt-2">
                      <Switch
                        id="entity-enabled-switch"
                        checked={draftEnabled}
                        disabled={!canOperate || saveEntitiesMutation.isPending}
                        onCheckedChange={(checked) => {
                          setDraftEnabled(Boolean(checked));
                          setIsSettingsDraftDirty(true);
                        }}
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
                        <span
                          title={
                            entity.lastSyncedAtUtc
                              ? formatUtcTimestamp(entity.lastSyncedAtUtc)
                              : undefined
                          }
                          className="font-mono text-sm tabular-nums"
                        >
                          {entity.lastSyncedAtUtc
                            ? formatLocalTimestamp(entity.lastSyncedAtUtc)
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
                      disabled={syncMutation.isPending || hasActiveRun || !entity.isEnabled}
                      onClick={() => void handleSyncNow(SyncStrategy.FULL_REFRESH)}
                      className="gap-1.5"
                    >
                      <RefreshCw aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>Run Full Refresh Once</span>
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
                        <span>Reset &amp; Re-backfill</span>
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
