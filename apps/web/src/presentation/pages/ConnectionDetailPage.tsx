import {
  type ApiProblem,
  Badge,
  Button,
  Checkbox,
  ConfirmActionDialog,
  DataTable,
  DataTableColumnHeader,
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
  FormGrid,
  FormRow,
  FormSection,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  Input,
  Label,
  PageHeader,
  RadioGroup,
  RadioGroupItem,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
  Skeleton,
  StatCard,
  StatusBadge,
  StatusTone,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import {
  CalendarClock,
  CheckCircle2,
  Compass,
  Database,
  Eye,
  Loader2,
  MoreHorizontal,
  Pause,
  Play,
  Power,
  RefreshCw,
  RotateCcw,
  Save,
  Search,
  Settings2,
  Square,
  Trash2,
  Webhook,
} from 'lucide-react';
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  useConnectionDetail,
  useDeleteConnection,
  useDiscoverConnectionEntities,
  useOperatorSession,
  useRemoveConnectionEntity,
  useResetEntityCheckpoint,
  useSaveConnectionEntities,
  useStopEntitySync,
  useTestConnection,
  useTriggerEntitySync,
  useUpdateConnection,
} from '../../application';
import {
  authTypeRequiresSecretRef,
  canExecuteReplay,
  canOperateCockpit,
  ConnectionAuthType,
  type ConnectionAuthTypeValue,
  type ConnectionEntityConfig,
  ConnectionStatus,
  type DiscoveredEntity,
  getProtocolEndpointMeta,
  type SaveConnectionEntityInput,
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
  computeNextSyncLabel,
  type ConnectionDetailTab,
  ConnectorIcon,
  formatScheduleBadge,
  mapCircuitBreakerTone,
  mapOpsStatusTone,
  parseScheduleToDraft,
  ReadOnlyFieldGrid,
  resolveConnectionStatusBadge,
  type ScheduleDraft,
  serializeScheduleDraft,
  SyncSchedulePicker,
} from '../shared';
import { ConnectionInboundRoutesTab } from '../components/connections/ConnectionInboundRoutesTab';

export interface ConnectionDetailPageProps {
  readonly connectionId: string;
  readonly initialTab?: ConnectionDetailTab;
  readonly onNavigate: CockpitNavigateFn;
}

const INITIAL_SYNC_WINDOW_OPTIONS: readonly {
  readonly value: SyncFromWindowValue;
  readonly label: string;
  readonly description: string;
}[] = [
  {
    value: SyncFromWindow.ALL,
    label: 'All Time',
    description: 'Backfill every historical record available from the source.',
  },
  {
    value: SyncFromWindow.LAST_30D,
    label: 'Last 30 Days',
    description: 'Backfill records updated within the last 30 days.',
  },
  {
    value: SyncFromWindow.LAST_7D,
    label: 'Last 7 Days',
    description: 'Backfill records updated within the last 7 days.',
  },
  {
    value: SyncFromWindow.LAST_24H,
    label: 'Last 24 Hours',
    description: 'Backfill only the last 24 hours of records.',
  },
  {
    value: SyncFromWindow.CUSTOM,
    label: 'Custom Date (UTC)',
    description: 'Backfill records starting from a specific UTC date and time.',
  },
];

function hasCompletedInitialSync(entity: ConnectionEntityConfig): boolean {
  return Boolean(entity.lastSyncedAtUtc || entity.checkpointCursor);
}

function formatBackfillWindowLabel(entity: ConnectionEntityConfig): string {
  if (entity.syncFrom === SyncFromWindow.CUSTOM && entity.syncFromAtUtc) {
    return `Since ${formatLocalTimestamp(entity.syncFromAtUtc)}`;
  }
  const match = INITIAL_SYNC_WINDOW_OPTIONS.find((opt) => opt.value === entity.syncFrom);
  return match ? match.label : 'All Time';
}

export function ConnectionDetailPage({
  connectionId,
  initialTab = 'connection',
  onNavigate,
}: ConnectionDetailPageProps): React.JSX.Element {
  const [activeTab, setActiveTab] = useState<ConnectionDetailTab>(initialTab);

  useEffect(() => {
    setActiveTab(initialTab);
  }, [initialTab]);

  const handleTabChange = (nextTab: ConnectionDetailTab): void => {
    setActiveTab(nextTab);
    onNavigate({ to: '/connections/$connectionId', connectionId, tab: nextTab });
  };
  const detailQuery = useConnectionDetail(connectionId);
  const updateMutation = useUpdateConnection();
  const testMutation = useTestConnection();
  const discoverMutation = useDiscoverConnectionEntities();
  const saveEntitiesMutation = useSaveConnectionEntities();
  const syncMutation = useTriggerEntitySync();
  const stopMutation = useStopEntitySync();
  const resetMutation = useResetEntityCheckpoint();
  const removeEntityMutation = useRemoveConnectionEntity();
  const deleteMutation = useDeleteConnection();

  const session = useOperatorSession();
  const canOperate = canOperateCockpit(session.capabilities);
  const canAdmin = canExecuteReplay(session.capabilities);

  // Editable Connection form state
  const [draftName, setDraftName] = useState('');
  const [draftEndpointUrl, setDraftEndpointUrl] = useState('');
  const [draftAuthType, setDraftAuthType] = useState<ConnectionAuthTypeValue>(
    ConnectionAuthType.NONE,
  );
  const [draftSecretRef, setDraftSecretRef] = useState('');
  const [draftMtlsCertPath, setDraftMtlsCertPath] = useState('');
  const [isConnectionFormDirty, setIsConnectionFormDirty] = useState(false);
  const hydratedConnectionIdRef = useRef<string | null>(null);
  const hydratedConnectionVersionRef = useRef<string | null>(null);

  // Entities tab state
  const [entitySearch, setEntitySearch] = useState('');
  const [selectedEntityIds, setSelectedEntityIds] = useState<ReadonlySet<string>>(new Set());
  const [isSyncingSelected, setIsSyncingSelected] = useState(false);

  const [discoverOpen, setDiscoverOpen] = useState(false);
  const [discoverSearch, setDiscoverSearch] = useState('');
  const [discoveredItems, setDiscoveredItems] = useState<readonly DiscoveredEntity[]>([]);
  const [selectedNames, setSelectedNames] = useState<ReadonlySet<string>>(new Set());

  // Initial Sync drawer state (Phase 1: Historical Backfill)
  const [initialSyncEntity, setInitialSyncEntity] = useState<ConnectionEntityConfig | null>(null);
  const [initialSyncFrom, setInitialSyncFrom] = useState<SyncFromWindowValue>(SyncFromWindow.ALL);
  const [initialSyncCustomUtc, setInitialSyncCustomUtc] = useState('');
  const [initialSyncError, setInitialSyncError] = useState<string | null>(null);
  const [isStartingInitialSync, setIsStartingInitialSync] = useState(false);

  // Ongoing Sync drawer state (Phase 2+: Scheduled Pull / Real-Time Webhook / Manual)
  const [ongoingSyncEntity, setOngoingSyncEntity] = useState<ConnectionEntityConfig | null>(null);
  const [ongoingSyncMode, setOngoingSyncMode] = useState<SyncModeValue>(SyncMode.SCHEDULED);
  const [ongoingScheduleDraft, setOngoingScheduleDraft] = useState<ScheduleDraft>(() =>
    parseScheduleToDraft('15m'),
  );
  const [ongoingSyncError, setOngoingSyncError] = useState<string | null>(null);

  const [bulkSyncProblem, setBulkSyncProblem] = useState<ApiProblem | null>(null);

  const [resetTarget, setResetTarget] = useState<ConnectionEntityConfig | null>(null);
  const [removeTarget, setRemoveTarget] = useState<ConnectionEntityConfig | null>(null);
  const [removeErrorMessage, setRemoveErrorMessage] = useState<string | null>(null);
  const [deleteDialogOpen, setDeleteDialogOpen] = useState(false);
  const [syncingEntityId, setSyncingEntityId] = useState<string | null>(null);

  const detail = detailQuery.data;
  const conn = detail?.connection;
  const entities = useMemo(() => detail?.entities ?? [], [detail?.entities]);
  const recentRuns = useMemo(() => detail?.recentRuns ?? [], [detail?.recentRuns]);

  const connVersion = conn
    ? `${conn.id}|${conn.updatedAtUtc}|${conn.name}|${conn.endpointUrl}|${conn.authType}|${conn.secretRef ?? ''}|${conn.mtlsCertPath ?? ''}`
    : null;

  useEffect(() => {
    if (!conn || !connVersion) return;
    const isDifferentConnection = hydratedConnectionIdRef.current !== conn.id;
    if (!isDifferentConnection && (isConnectionFormDirty || hydratedConnectionVersionRef.current === connVersion)) {
      return;
    }
    hydratedConnectionIdRef.current = conn.id;
    hydratedConnectionVersionRef.current = connVersion;
    setDraftName(conn.name);
    setDraftEndpointUrl(conn.endpointUrl);
    setDraftAuthType(conn.authType);
    setDraftSecretRef(conn.secretRef ?? '');
    setDraftMtlsCertPath(conn.mtlsCertPath ?? '');
    if (isDifferentConnection) {
      setIsConnectionFormDirty(false);
    }
  }, [conn, connVersion, isConnectionFormDirty]);

  useEffect(() => {
    const validIds = new Set(entities.map((e) => e.id));
    setSelectedEntityIds((prev) => {
      if (prev.size === 0) return prev;
      let changed = false;
      const next = new Set<string>();
      for (const id of prev) {
        if (validIds.has(id)) next.add(id);
        else changed = true;
      }
      return changed ? next : prev;
    });
  }, [entities]);

  const endpointMeta = conn ? getProtocolEndpointMeta(conn.protocol) : null;
  const supportsDiscovery = endpointMeta?.supportsDiscovery ?? false;
  const requiresSecretRef = authTypeRequiresSecretRef(draftAuthType);
  const requiresMtlsCert = draftAuthType === ConnectionAuthType.MTLS;

  const connectionDirty = Boolean(
    conn &&
      (draftName.trim() !== conn.name ||
        draftEndpointUrl.trim() !== conn.endpointUrl ||
        draftAuthType !== conn.authType ||
        (requiresSecretRef ? draftSecretRef.trim() !== (conn.secretRef ?? '') : false) ||
        (requiresMtlsCert ? draftMtlsCertPath.trim() !== (conn.mtlsCertPath ?? '') : false)),
  );

  const latestRunByEntityId = useMemo(() => {
    const map = new Map<string, SyncRun>();
    for (const run of recentRuns) {
      if (!map.has(run.connectionEntityId)) {
        map.set(run.connectionEntityId, run);
      }
    }
    return map;
  }, [recentRuns]);

  const entitySummary = useMemo(() => {
    let enabledCount = 0;
    let automatedCount = 0;
    let totalRecords = 0;
    let activeSyncCount = 0;
    let failedCount = 0;
    let latestSyncedIso: string | null = null;
    let latestSyncedMs = 0;

    for (const entity of entities) {
      if (entity.isEnabled) enabledCount += 1;
      if (
        entity.isEnabled &&
        (entity.syncMode === SyncMode.SCHEDULED || entity.syncMode === SyncMode.WEBHOOK)
      ) {
        automatedCount += 1;
      }
      totalRecords += entity.totalRecordsSynced;
      const latestRun = latestRunByEntityId.get(entity.id);
      if (
        latestRun?.status === SyncRunStatus.RUNNING ||
        latestRun?.status === SyncRunStatus.QUEUED
      ) {
        activeSyncCount += 1;
      }
      if (latestRun?.status === SyncRunStatus.FAILED) {
        failedCount += 1;
      }
      if (entity.lastSyncedAtUtc) {
        const ms = Date.parse(entity.lastSyncedAtUtc);
        if (!Number.isNaN(ms) && ms > latestSyncedMs) {
          latestSyncedMs = ms;
          latestSyncedIso = entity.lastSyncedAtUtc;
        }
      }
    }

    return {
      total: entities.length,
      enabledCount,
      automatedCount,
      totalRecords,
      activeSyncCount,
      failedCount,
      latestSyncedIso,
    };
  }, [entities, latestRunByEntityId]);

  const filteredEntities = useMemo(() => {
    const q = entitySearch.trim().toLowerCase();
    if (!q) return entities;
    return entities.filter(
      (entity) =>
        entity.sourceEntityName.toLowerCase().includes(q) ||
        entity.canonicalEntityType.toLowerCase().includes(q),
    );
  }, [entities, entitySearch]);

  const pendingInitialEntities = useMemo(
    () => filteredEntities.filter((e) => !hasCompletedInitialSync(e)),
    [filteredEntities],
  );

  const ongoingEntities = useMemo(
    () => filteredEntities.filter((e) => hasCompletedInitialSync(e)),
    [filteredEntities],
  );

  const selectablePending = useMemo(
    () => pendingInitialEntities.filter((e) => e.isEnabled),
    [pendingInitialEntities],
  );
  const selectableOngoing = useMemo(
    () => ongoingEntities.filter((e) => e.isEnabled),
    [ongoingEntities],
  );

  const selectedEnabledCount = useMemo(
    () => entities.filter((e) => e.isEnabled && selectedEntityIds.has(e.id)).length,
    [entities, selectedEntityIds],
  );

  const allPendingSelected =
    selectablePending.length > 0 && selectablePending.every((e) => selectedEntityIds.has(e.id));
  const somePendingSelected =
    selectablePending.some((e) => selectedEntityIds.has(e.id)) && !allPendingSelected;

  const allOngoingSelected =
    selectableOngoing.length > 0 && selectableOngoing.every((e) => selectedEntityIds.has(e.id));
  const someOngoingSelected =
    selectableOngoing.some((e) => selectedEntityIds.has(e.id)) && !allOngoingSelected;

  const mutationProblem =
    bulkSyncProblem ??
    (updateMutation.data && !updateMutation.data.ok ? updateMutation.data.error : null) ??
    (testMutation.data && !testMutation.data.ok ? testMutation.data.error : null) ??
    (discoverMutation.data && !discoverMutation.data.ok ? discoverMutation.data.error : null) ??
    (saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
      ? saveEntitiesMutation.data.error
      : null) ??
    (syncMutation.data && !syncMutation.data.ok ? syncMutation.data.error : null) ??
    (stopMutation.data && !stopMutation.data.ok ? stopMutation.data.error : null) ??
    (resetMutation.data && !resetMutation.data.ok ? resetMutation.data.error : null) ??
    (removeEntityMutation.data && !removeEntityMutation.data.ok
      ? removeEntityMutation.data.error
      : null) ??
    (deleteMutation.data && !deleteMutation.data.ok ? deleteMutation.data.error : null);

  const resetUpdateMutation = updateMutation.reset;
  const resetTestMutation = testMutation.reset;
  const resetDiscoverMutation = discoverMutation.reset;
  const resetSaveEntitiesMutation = saveEntitiesMutation.reset;
  const resetSyncMutation = syncMutation.reset;
  const resetStopMutation = stopMutation.reset;
  const resetResetMutation = resetMutation.reset;
  const resetRemoveEntityMutation = removeEntityMutation.reset;
  const resetDeleteMutation = deleteMutation.reset;
  const mutateSaveEntities = saveEntitiesMutation.mutate;
  const mutateSyncAsync = syncMutation.mutateAsync;

  const clearMutationErrors = useCallback((): void => {
    resetUpdateMutation();
    resetTestMutation();
    resetDiscoverMutation();
    resetSaveEntitiesMutation();
    resetSyncMutation();
    resetStopMutation();
    resetResetMutation();
    resetRemoveEntityMutation();
    resetDeleteMutation();
  }, [
    resetDeleteMutation,
    resetDiscoverMutation,
    resetRemoveEntityMutation,
    resetResetMutation,
    resetSaveEntitiesMutation,
    resetStopMutation,
    resetSyncMutation,
    resetTestMutation,
    resetUpdateMutation,
  ]);

  const handleSaveConnection = async (event: React.FormEvent<HTMLFormElement>): Promise<void> => {
    event.preventDefault();
    if (!conn) return;
    clearMutationErrors();
    const res = await updateMutation.mutateAsync({
      connectionId: conn.id,
      name: draftName.trim(),
      endpointUrl: draftEndpointUrl.trim(),
      authType: draftAuthType,
      secretRef: requiresSecretRef ? draftSecretRef.trim() || null : null,
      mtlsCertPath: requiresMtlsCert ? draftMtlsCertPath.trim() || null : null,
    });
    if (res.ok) {
      hydratedConnectionVersionRef.current = null;
      setIsConnectionFormDirty(false);
    }
  };

  const handleToggleConnectionStatus = async (): Promise<void> => {
    if (!conn) return;
    clearMutationErrors();
    const nextStatus =
      conn.status === ConnectionStatus.ACTIVE
        ? ConnectionStatus.DISABLED
        : ConnectionStatus.ACTIVE;
    await updateMutation.mutateAsync({
      connectionId: conn.id,
      status: nextStatus,
    });
  };

  const handleToggleSelectGroup = useCallback(
    (group: readonly ConnectionEntityConfig[], allSelected: boolean): void => {
      setSelectedEntityIds((prev) => {
        const next = new Set(prev);
        if (allSelected) {
          for (const entity of group) {
            next.delete(entity.id);
          }
        } else {
          for (const entity of group) {
            next.add(entity.id);
          }
        }
        return next;
      });
    },
    [],
  );

  const handleToggleEntitySelection = useCallback((entityId: string): void => {
    setSelectedEntityIds((prev) => {
      const next = new Set(prev);
      if (next.has(entityId)) next.delete(entityId);
      else next.add(entityId);
      return next;
    });
  }, []);

  const handleTest = async (): Promise<void> => {
    clearMutationErrors();
    await testMutation.mutateAsync(connectionId);
  };

  const handleDiscover = async (): Promise<void> => {
    clearMutationErrors();
    setDiscoverSearch('');
    setDiscoverOpen(true);
    const res = await discoverMutation.mutateAsync(connectionId);
    if (res.ok) {
      setDiscoveredItems(res.value);
      setSelectedNames(
        new Set(
          res.value
            .filter((item) => !item.alreadySelected && item.canonicalEntityType !== null)
            .map((item) => item.name),
        ),
      );
    }
  };

  const filteredDiscovered = useMemo(() => {
    const q = discoverSearch.trim().toLowerCase();
    if (!q) return discoveredItems;
    return discoveredItems.filter(
      (item) =>
        item.name.toLowerCase().includes(q) ||
        (item.canonicalEntityType ?? '').toLowerCase().includes(q) ||
        item.primaryKey.toLowerCase().includes(q),
    );
  }, [discoverSearch, discoveredItems]);

  const availableDiscovered = useMemo(
    () =>
      discoveredItems.filter(
        (item) => !item.alreadySelected && item.canonicalEntityType !== null,
      ),
    [discoveredItems],
  );

  const selectableVisibleDiscovered = useMemo(
    () =>
      filteredDiscovered.filter(
        (item) => !item.alreadySelected && item.canonicalEntityType !== null,
      ),
    [filteredDiscovered],
  );

  const allDiscoveredVisibleSelected =
    selectableVisibleDiscovered.length > 0 &&
    selectableVisibleDiscovered.every((item) => selectedNames.has(item.name));

  const handleToggleAllDiscovered = (): void => {
    setSelectedNames((prev) => {
      const next = new Set(prev);
      for (const item of selectableVisibleDiscovered) {
        if (allDiscoveredVisibleSelected) next.delete(item.name);
        else next.add(item.name);
      }
      return next;
    });
  };

  const handleToggleDiscovered = (entityName: string): void => {
    setSelectedNames((prev) => {
      const next = new Set(prev);
      if (next.has(entityName)) next.delete(entityName);
      else next.add(entityName);
      return next;
    });
  };

  const handleAddSelectedEntities = async (): Promise<void> => {
    const toSave: SaveConnectionEntityInput[] = [];
    for (const item of discoveredItems) {
      if (
        item.alreadySelected ||
        item.canonicalEntityType === null ||
        !selectedNames.has(item.name)
      ) {
        continue;
      }
      toSave.push({
        sourceEntityName: item.name,
        canonicalEntityType: item.canonicalEntityType,
        isEnabled: true,
        syncMode: SyncMode.MANUAL,
        syncStrategy: SyncStrategy.INCREMENTAL,
        syncFrom: SyncFromWindow.ALL,
        scheduleInterval: null,
        entitySchema: {
          primary_key: item.primaryKey,
          fields: item.fields.map((f) => ({
            name: f.name,
            field_type: f.fieldType,
            nullable: f.nullable,
          })),
        },
      });
    }
    if (toSave.length === 0) {
      setDiscoverOpen(false);
      return;
    }
    clearMutationErrors();
    const res = await saveEntitiesMutation.mutateAsync({ connectionId, entities: toSave });
    if (res.ok) {
      setDiscoverOpen(false);
    }
  };

  const openInitialSyncDialog = useCallback((entity: ConnectionEntityConfig): void => {
    setInitialSyncEntity(entity);
    setInitialSyncFrom(entity.syncFrom);
    setInitialSyncCustomUtc(entity.syncFromAtUtc ? entity.syncFromAtUtc.slice(0, 16) : '');
    setInitialSyncError(null);
  }, []);

  const openOngoingSyncDialog = useCallback((entity: ConnectionEntityConfig): void => {
    setOngoingSyncEntity(entity);
    setOngoingSyncMode(
      entity.syncMode === SyncMode.MANUAL ? SyncMode.SCHEDULED : entity.syncMode,
    );
    setOngoingScheduleDraft(parseScheduleToDraft(entity.scheduleInterval));
    setOngoingSyncError(null);
  }, []);

  const handleToggleEntityEnabled = useCallback(
    (entity: ConnectionEntityConfig): void => {
      clearMutationErrors();
      mutateSaveEntities({
        connectionId,
        entities: [
          {
            sourceEntityName: entity.sourceEntityName,
            canonicalEntityType: entity.canonicalEntityType,
            isEnabled: !entity.isEnabled,
            syncMode: entity.syncMode,
            syncStrategy: entity.syncStrategy,
            syncFrom: entity.syncFrom,
            syncFromAtUtc: entity.syncFrom === SyncFromWindow.CUSTOM ? entity.syncFromAtUtc : null,
            scheduleInterval:
              entity.syncMode === SyncMode.SCHEDULED ? (entity.scheduleInterval ?? '15m') : null,
            entitySchema: entity.entitySchema,
          },
        ],
      });
    },
    [clearMutationErrors, connectionId, mutateSaveEntities],
  );

  const handleSyncEntityNow = useCallback(
    async (
      entity: ConnectionEntityConfig,
      strategyOverride?: SyncStrategyValue,
    ): Promise<boolean> => {
      clearMutationErrors();
      setSyncingEntityId(entity.id);
      try {
        const res = await mutateSyncAsync({
          connectionId,
          entityId: entity.id,
          syncStrategy: strategyOverride,
        });
        return res.ok;
      } finally {
        setSyncingEntityId(null);
      }
    },
    [clearMutationErrors, connectionId, mutateSyncAsync],
  );

  const handleStartInitialSync = async (): Promise<void> => {
    if (!initialSyncEntity || isStartingInitialSync) return;
    let customIso: string | null = null;
    if (initialSyncFrom === SyncFromWindow.CUSTOM) {
      const parsedMs = initialSyncCustomUtc ? Date.parse(`${initialSyncCustomUtc}:00Z`) : Number.NaN;
      if (!initialSyncCustomUtc || Number.isNaN(parsedMs)) {
        setInitialSyncError('Select a valid UTC start date and time.');
        return;
      }
      customIso = new Date(parsedMs).toISOString();
    }
    setInitialSyncError(null);
    clearMutationErrors();
    setIsStartingInitialSync(true);
    try {
      const saveRes = await saveEntitiesMutation.mutateAsync({
        connectionId,
        entities: [
          {
            sourceEntityName: initialSyncEntity.sourceEntityName,
            canonicalEntityType: initialSyncEntity.canonicalEntityType,
            isEnabled: true,
            syncMode: SyncMode.MANUAL,
            syncStrategy: SyncStrategy.INCREMENTAL,
            syncFrom: initialSyncFrom,
            syncFromAtUtc: customIso,
            scheduleInterval: null,
            entitySchema: initialSyncEntity.entitySchema,
          },
        ],
      });
      if (!saveRes.ok) {
        return;
      }
      const started = await handleSyncEntityNow(initialSyncEntity, SyncStrategy.INCREMENTAL);
      if (started) {
        setInitialSyncEntity(null);
      }
    } finally {
      setIsStartingInitialSync(false);
    }
  };

  const handleSaveOngoingSync = async (): Promise<void> => {
    if (!ongoingSyncEntity) return;
    let resolvedScheduleInterval: string | null = null;
    if (ongoingSyncMode === SyncMode.SCHEDULED) {
      const parsed = serializeScheduleDraft(ongoingScheduleDraft);
      if (!parsed.ok) {
        setOngoingSyncError(parsed.error);
        return;
      }
      resolvedScheduleInterval = parsed.value;
    }
    setOngoingSyncError(null);
    clearMutationErrors();
    const res = await saveEntitiesMutation.mutateAsync({
      connectionId,
      entities: [
        {
          sourceEntityName: ongoingSyncEntity.sourceEntityName,
          canonicalEntityType: ongoingSyncEntity.canonicalEntityType,
          isEnabled: ongoingSyncEntity.isEnabled,
          syncMode: ongoingSyncMode,
          syncStrategy: SyncStrategy.INCREMENTAL,
          syncFrom: ongoingSyncEntity.syncFrom,
          syncFromAtUtc:
            ongoingSyncEntity.syncFrom === SyncFromWindow.CUSTOM
              ? ongoingSyncEntity.syncFromAtUtc
              : null,
          scheduleInterval: resolvedScheduleInterval,
          entitySchema: ongoingSyncEntity.entitySchema,
        },
      ],
    });
    if (res.ok) {
      setOngoingSyncEntity(null);
    }
  };

  const handleStopEntity = useCallback(
    async (entity: ConnectionEntityConfig): Promise<void> => {
      clearMutationErrors();
      await stopMutation.mutateAsync({
        connectionId,
        entityId: entity.id,
        clearSchedule: true,
      });
    },
    [clearMutationErrors, connectionId, stopMutation],
  );

  const handleSyncSelected = async (): Promise<void> => {
    const targets = entities.filter((e) => e.isEnabled && selectedEntityIds.has(e.id));
    if (targets.length === 0 || isSyncingSelected) return;
    clearMutationErrors();
    setBulkSyncProblem(null);
    setIsSyncingSelected(true);
    try {
      for (const entity of targets) {
        const res = await syncMutation.mutateAsync({
          connectionId,
          entityId: entity.id,
        });
        if (!res.ok) {
          setBulkSyncProblem(res.error);
          break;
        }
      }
    } catch (error) {
      setBulkSyncProblem({
        code: 'NETWORK_FAILURE',
        status: 0,
        message: error instanceof Error ? error.message : 'Unable to trigger bulk sync.',
      });
    } finally {
      setIsSyncingSelected(false);
    }
  };

  const handleConfirmReset = async ({ reason }: { readonly reason: string }): Promise<boolean> => {
    if (!resetTarget) return false;
    clearMutationErrors();
    const res = await resetMutation.mutateAsync({
      connectionId,
      entityId: resetTarget.id,
      reason,
    });
    if (res.ok) {
      setResetTarget(null);
      return true;
    }
    return false;
  };

  const handleConfirmRemoveEntity = async (): Promise<void> => {
    if (!removeTarget) return;
    clearMutationErrors();
    setRemoveErrorMessage(null);
    const res = await removeEntityMutation.mutateAsync({
      connectionId,
      entityId: removeTarget.id,
    });
    if (res.ok) {
      setRemoveTarget(null);
    } else {
      setRemoveErrorMessage(res.error.message || 'Failed to remove entity.');
    }
  };

  const handleConfirmDelete = async (): Promise<void> => {
    clearMutationErrors();
    const res = await deleteMutation.mutateAsync(connectionId);
    if (res.ok) {
      setDeleteDialogOpen(false);
      onNavigate({ to: '/connections', tab: 'active' });
    }
  };

  const initialEntityColumns = useMemo<ColumnDef<ConnectionEntityConfig>[]>(() => {
    const cols: ColumnDef<ConnectionEntityConfig>[] = [];

    if (canOperate) {
      cols.push({
        id: 'select',
        size: 40,
        meta: { stopRowClick: true },
        header: () => (
          <Checkbox
            checked={allPendingSelected ? true : somePendingSelected ? 'indeterminate' : false}
            onCheckedChange={() => handleToggleSelectGroup(selectablePending, allPendingSelected)}
            aria-label="Select all entities pending initial sync"
          />
        ),
        cell: ({ row }) => (
          <Checkbox
            checked={row.original.isEnabled && selectedEntityIds.has(row.original.id)}
            disabled={!row.original.isEnabled}
            onCheckedChange={() => handleToggleEntitySelection(row.original.id)}
            aria-label={`Select ${row.original.sourceEntityName}`}
          />
        ),
      });
    }

    cols.push(
      {
        accessorKey: 'sourceEntityName',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Entity" />,
        cell: ({ row }) => {
          const entity = row.original;
          return (
            <button
              type="button"
              onClick={() =>
                onNavigate({
                  to: '/connections/$connectionId/entities/$entityId',
                  connectionId,
                  entityId: entity.id,
                })
              }
              className={`cursor-pointer text-left font-mono text-sm font-semibold transition-colors hover:text-primary hover:underline ${
                entity.isEnabled ? 'text-foreground' : 'text-muted-foreground'
              }`}
            >
              {entity.sourceEntityName}
            </button>
          );
        },
      },
      {
        id: 'backfillWindow',
        header: 'Backfill Window',
        cell: ({ row }) => (
          <span className="text-xs text-muted-foreground">
            {formatBackfillWindowLabel(row.original)}
          </span>
        ),
      },
      {
        id: 'initialStatus',
        header: 'Status',
        cell: ({ row }) => {
          const entity = row.original;
          const latestRun = latestRunByEntityId.get(entity.id);
          const isSyncing =
            syncingEntityId === entity.id ||
            latestRun?.status === SyncRunStatus.RUNNING ||
            latestRun?.status === SyncRunStatus.QUEUED;

          let badge: React.JSX.Element;
          let tooltip: string;

          if (!entity.isEnabled) {
            badge = <StatusBadge label="PAUSED" tone={StatusTone.NEUTRAL} />;
            tooltip = 'Entity is paused — use ⋯ → Resume Entity to re-enable syncing';
          } else if (isSyncing) {
            badge = <StatusBadge label="SYNCING" tone={StatusTone.REPLAY} />;
            tooltip = 'Initial backfill in progress — status refreshes automatically';
          } else if (latestRun?.status === SyncRunStatus.FAILED) {
            badge = <StatusBadge label="FAILED" tone={StatusTone.CRITICAL} />;
            tooltip = latestRun.errorDetail ?? 'Initial sync failed — click Retry Initial Sync';
          } else if (latestRun?.status === SyncRunStatus.CANCELED) {
            badge = <StatusBadge label="STOPPED" tone={StatusTone.NEUTRAL} />;
            tooltip = 'Initial sync was stopped before completing';
          } else {
            badge = <StatusBadge label="NOT SYNCED" tone={StatusTone.NEUTRAL} />;
            tooltip = 'Click Initial Sync to run the one-time historical backfill';
          }

          return <div title={tooltip}>{badge}</div>;
        },
      },
      {
        id: 'initialActions',
        header: 'Action',
        meta: { stopRowClick: true },
        cell: ({ row }) => {
          const entity = row.original;
          const latestRun = latestRunByEntityId.get(entity.id);
          const isSyncing =
            syncingEntityId === entity.id ||
            latestRun?.status === SyncRunStatus.RUNNING ||
            latestRun?.status === SyncRunStatus.QUEUED;
          const isFailed = latestRun?.status === SyncRunStatus.FAILED;

          return (
            <div className="flex items-center gap-1.5">
              {canOperate ? (
                <Button
                  type="button"
                  variant="default"
                  size="sm"
                  disabled={isSyncing || !entity.isEnabled || isSyncingSelected}
                  onClick={() => openInitialSyncDialog(entity)}
                  className="h-7 gap-1 px-2.5 text-xs"
                >
                  {isSyncing ? (
                    <Loader2 aria-hidden="true" className="h-3 w-3 animate-spin" />
                  ) : (
                    <Play aria-hidden="true" className="h-3 w-3" />
                  )}
                  <span>
                    {isSyncing ? 'Syncing' : isFailed ? 'Retry Initial Sync' : 'Initial Sync'}
                  </span>
                </Button>
              ) : null}

              {canOperate && isSyncing ? (
                <Button
                  type="button"
                  variant="destructiveGhost"
                  size="sm"
                  disabled={stopMutation.isPending}
                  aria-label={`Stop sync for ${entity.sourceEntityName}`}
                  onClick={() => void handleStopEntity(entity)}
                  className="h-7 gap-1 px-2.5 text-xs"
                >
                  <Square aria-hidden="true" className="h-2.5 w-2.5" />
                  <span>Stop</span>
                </Button>
              ) : null}

              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    aria-label={`More actions for ${entity.sourceEntityName}`}
                    className="h-7 w-7 p-0 text-foreground"
                  >
                    <MoreHorizontal aria-hidden="true" className="h-4 w-4" />
                  </Button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end" className="w-56">
                  <DropdownMenuItem
                    onSelect={() =>
                      onNavigate({
                        to: '/connections/$connectionId/entities/$entityId',
                        connectionId,
                        entityId: entity.id,
                      })
                    }
                  >
                    <Eye aria-hidden="true" className="mr-2 h-4 w-4" />
                    <span>View Entity Details</span>
                  </DropdownMenuItem>
                  {canOperate ? (
                    <DropdownMenuItem onSelect={() => handleToggleEntityEnabled(entity)}>
                      {entity.isEnabled ? (
                        <>
                          <Pause aria-hidden="true" className="mr-2 h-4 w-4" />
                          <span>Pause Entity</span>
                        </>
                      ) : (
                        <>
                          <Play aria-hidden="true" className="mr-2 h-4 w-4" />
                          <span>Resume Entity</span>
                        </>
                      )}
                    </DropdownMenuItem>
                  ) : null}
                  {canOperate ? (
                    <>
                      <DropdownMenuSeparator />
                      <DropdownMenuItem
                        className="text-destructive focus:text-destructive"
                        onSelect={() => {
                          setRemoveErrorMessage(null);
                          setRemoveTarget(entity);
                        }}
                      >
                        <Trash2 aria-hidden="true" className="mr-2 h-4 w-4" />
                        <span>Remove Entity</span>
                      </DropdownMenuItem>
                    </>
                  ) : null}
                </DropdownMenuContent>
              </DropdownMenu>
            </div>
          );
        },
      },
    );

    return cols;
  }, [
    allPendingSelected,
    canOperate,
    connectionId,
    handleStopEntity,
    handleToggleEntityEnabled,
    handleToggleEntitySelection,
    handleToggleSelectGroup,
    isSyncingSelected,
    latestRunByEntityId,
    onNavigate,
    openInitialSyncDialog,
    selectablePending,
    selectedEntityIds,
    somePendingSelected,
    stopMutation.isPending,
    syncingEntityId,
  ]);

  const ongoingEntityColumns = useMemo<ColumnDef<ConnectionEntityConfig>[]>(() => {
    const cols: ColumnDef<ConnectionEntityConfig>[] = [];

    if (canOperate) {
      cols.push({
        id: 'select',
        size: 40,
        meta: { stopRowClick: true },
        header: () => (
          <Checkbox
            checked={allOngoingSelected ? true : someOngoingSelected ? 'indeterminate' : false}
            onCheckedChange={() => handleToggleSelectGroup(selectableOngoing, allOngoingSelected)}
            aria-label="Select all active entities"
          />
        ),
        cell: ({ row }) => (
          <Checkbox
            checked={row.original.isEnabled && selectedEntityIds.has(row.original.id)}
            disabled={!row.original.isEnabled}
            onCheckedChange={() => handleToggleEntitySelection(row.original.id)}
            aria-label={`Select ${row.original.sourceEntityName}`}
          />
        ),
      });
    }

    cols.push(
      {
        accessorKey: 'sourceEntityName',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Entity" />,
        cell: ({ row }) => {
          const entity = row.original;
          return (
            <button
              type="button"
              onClick={() =>
                onNavigate({
                  to: '/connections/$connectionId/entities/$entityId',
                  connectionId,
                  entityId: entity.id,
                })
              }
              className={`cursor-pointer text-left font-mono text-sm font-semibold transition-colors hover:text-primary hover:underline ${
                entity.isEnabled ? 'text-foreground' : 'text-muted-foreground'
              }`}
            >
              {entity.sourceEntityName}
            </button>
          );
        },
      },
      {
        id: 'ongoingSync',
        header: 'Ongoing Sync',
        cell: ({ row }) => {
          const entity = row.original;
          const latestRun = latestRunByEntityId.get(entity.id);
          const isSyncing =
            syncingEntityId === entity.id ||
            latestRun?.status === SyncRunStatus.RUNNING ||
            latestRun?.status === SyncRunStatus.QUEUED;
          const nextSyncLabel = computeNextSyncLabel(entity);

          let badge: React.JSX.Element;
          let subtitle: string | null = null;
          let tooltip: string;

          if (!entity.isEnabled) {
            badge = <StatusBadge label="PAUSED" tone={StatusTone.NEUTRAL} />;
            tooltip = 'Entity is paused — use ⋯ → Resume Entity to re-enable syncing';
          } else if (isSyncing) {
            badge = <StatusBadge label="SYNCING" tone={StatusTone.REPLAY} />;
            tooltip = 'Ongoing sync run in progress — status refreshes automatically';
          } else if (latestRun?.status === SyncRunStatus.FAILED) {
            badge = <StatusBadge label="FAILED" tone={StatusTone.CRITICAL} />;
            tooltip = latestRun.errorDetail ?? 'Last sync run failed';
          } else if (latestRun?.status === SyncRunStatus.PARTIAL) {
            badge = <StatusBadge label="PARTIAL" tone={StatusTone.WARNING} />;
            tooltip = 'Last sync completed with partial records';
          } else if (entity.syncMode === SyncMode.SCHEDULED) {
            badge = (
              <StatusBadge
                label={formatScheduleBadge(entity.scheduleInterval)}
                tone={StatusTone.HEALTHY}
              />
            );
            subtitle = nextSyncLabel;
            tooltip = nextSyncLabel
              ? `Scheduled incremental pull · ${nextSyncLabel}`
              : 'Scheduled incremental pull active';
          } else if (entity.syncMode === SyncMode.WEBHOOK) {
            badge = <StatusBadge label="Real-Time Webhook" tone={StatusTone.HEALTHY} />;
            tooltip = 'Receiving real-time HMAC-signed webhook updates';
          } else {
            badge = <StatusBadge label="Manual" tone={StatusTone.NEUTRAL} />;
            tooltip = 'Initial sync complete — click Automate Sync for scheduled or webhook updates';
          }

          return (
            <div title={tooltip} className="flex flex-wrap items-center gap-2">
              {badge}
              {subtitle ? (
                <span className="text-xs tabular-nums text-muted-foreground">{subtitle}</span>
              ) : null}
            </div>
          );
        },
      },
      {
        accessorKey: 'totalRecordsSynced',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Records" />,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => {
          const entity = row.original;
          return (
            <button
              type="button"
              onClick={() =>
                onNavigate({
                  to: '/connections/$connectionId/entities/$entityId',
                  connectionId,
                  entityId: entity.id,
                })
              }
              aria-label={`View ${entity.totalRecordsSynced} synced records for ${entity.sourceEntityName}`}
              className="inline-flex cursor-pointer items-center gap-1 rounded px-1.5 py-0.5 font-mono text-sm tabular-nums text-foreground transition-colors hover:bg-muted hover:text-primary"
            >
              <Database aria-hidden="true" className="h-3.5 w-3.5 text-muted-foreground" />
              <span>{entity.totalRecordsSynced.toLocaleString()}</span>
            </button>
          );
        },
      },
      {
        accessorKey: 'lastSyncedAtUtc',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Last Sync" />,
        cell: ({ row }) => {
          const entity = row.original;
          if (!entity.lastSyncedAtUtc) {
            return <span className="text-xs text-muted-foreground">Never</span>;
          }
          return (
            <div title={formatUtcTimestamp(entity.lastSyncedAtUtc)} className="flex flex-col">
              <span className="font-mono text-xs tabular-nums text-foreground">
                {formatLocalTimestamp(entity.lastSyncedAtUtc)}
              </span>
              <span className="text-[11px] text-muted-foreground">
                {formatRelativeTime(entity.lastSyncedAtUtc)}
              </span>
            </div>
          );
        },
      },
      {
        id: 'ongoingActions',
        header: 'Action',
        meta: { stopRowClick: true },
        cell: ({ row }) => {
          const entity = row.original;
          const latestRun = latestRunByEntityId.get(entity.id);
          const isSyncing =
            syncingEntityId === entity.id ||
            latestRun?.status === SyncRunStatus.RUNNING ||
            latestRun?.status === SyncRunStatus.QUEUED;
          const canStop = isSyncing || entity.syncMode === SyncMode.SCHEDULED;

          return (
            <div className="flex items-center gap-1.5">
              {canOperate && entity.syncMode === SyncMode.MANUAL ? (
                <Button
                  type="button"
                  variant="default"
                  size="sm"
                  disabled={isSyncing || !entity.isEnabled}
                  onClick={() => openOngoingSyncDialog(entity)}
                  className="h-7 gap-1 px-2.5 text-xs"
                >
                  {isSyncing ? (
                    <Loader2 aria-hidden="true" className="h-3 w-3 animate-spin" />
                  ) : (
                    <CalendarClock aria-hidden="true" className="h-3 w-3" />
                  )}
                  <span>{isSyncing ? 'Syncing' : 'Automate Sync'}</span>
                </Button>
              ) : null}

              {canOperate && entity.syncMode === SyncMode.SCHEDULED ? (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={() => openOngoingSyncDialog(entity)}
                  className="h-7 gap-1 px-2.5 text-xs"
                >
                  <Settings2 aria-hidden="true" className="h-3 w-3" />
                  <span>Configure</span>
                </Button>
              ) : null}

              {canOperate && entity.syncMode === SyncMode.WEBHOOK ? (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={() => openOngoingSyncDialog(entity)}
                  className="h-7 gap-1 px-2.5 text-xs"
                >
                  <Webhook aria-hidden="true" className="h-3 w-3" />
                  <span>Webhook</span>
                </Button>
              ) : null}

              {canOperate && canStop ? (
                <Button
                  type="button"
                  variant="destructiveGhost"
                  size="sm"
                  disabled={stopMutation.isPending}
                  aria-label={`Stop sync for ${entity.sourceEntityName}`}
                  onClick={() => void handleStopEntity(entity)}
                  className="h-7 gap-1 px-2.5 text-xs"
                >
                  <Square aria-hidden="true" className="h-2.5 w-2.5" />
                  <span>Stop</span>
                </Button>
              ) : null}

              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    aria-label={`More actions for ${entity.sourceEntityName}`}
                    className="h-7 w-7 p-0 text-foreground"
                  >
                    <MoreHorizontal aria-hidden="true" className="h-4 w-4" />
                  </Button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end" className="w-56">
                  <DropdownMenuItem
                    onSelect={() =>
                      onNavigate({
                        to: '/connections/$connectionId/entities/$entityId',
                        connectionId,
                        entityId: entity.id,
                      })
                    }
                  >
                    <Eye aria-hidden="true" className="mr-2 h-4 w-4" />
                    <span>Inspect Normalized Data</span>
                  </DropdownMenuItem>
                  {canOperate ? (
                    <DropdownMenuItem onSelect={() => openOngoingSyncDialog(entity)}>
                      <Settings2 aria-hidden="true" className="mr-2 h-4 w-4" />
                      <span>Configure Ongoing Sync</span>
                    </DropdownMenuItem>
                  ) : null}
                  {canOperate ? (
                    <DropdownMenuItem
                      disabled={!entity.isEnabled || isSyncing || isSyncingSelected}
                      onSelect={() => void handleSyncEntityNow(entity)}
                    >
                      <Play aria-hidden="true" className="mr-2 h-4 w-4" />
                      <span>
                        {entity.syncMode === SyncMode.MANUAL ? 'Sync Now' : 'Run Catch-Up Now'}
                      </span>
                    </DropdownMenuItem>
                  ) : null}
                  {canOperate ? (
                    <DropdownMenuItem
                      disabled={!entity.isEnabled || isSyncing}
                      onSelect={() => void handleSyncEntityNow(entity, SyncStrategy.FULL_REFRESH)}
                    >
                      <RefreshCw aria-hidden="true" className="mr-2 h-4 w-4" />
                      <span>Run Full Refresh Once</span>
                    </DropdownMenuItem>
                  ) : null}
                  {canOperate ? (
                    <DropdownMenuItem onSelect={() => handleToggleEntityEnabled(entity)}>
                      {entity.isEnabled ? (
                        <>
                          <Pause aria-hidden="true" className="mr-2 h-4 w-4" />
                          <span>Pause Entity</span>
                        </>
                      ) : (
                        <>
                          <Play aria-hidden="true" className="mr-2 h-4 w-4" />
                          <span>Resume Entity</span>
                        </>
                      )}
                    </DropdownMenuItem>
                  ) : null}
                  {canAdmin ? (
                    <>
                      <DropdownMenuSeparator />
                      <DropdownMenuItem onSelect={() => setResetTarget(entity)}>
                        <RotateCcw aria-hidden="true" className="mr-2 h-4 w-4" />
                        <span>Reset &amp; Re-backfill</span>
                      </DropdownMenuItem>
                    </>
                  ) : null}
                  {canOperate ? (
                    <>
                      <DropdownMenuSeparator />
                      <DropdownMenuItem
                        className="text-destructive focus:text-destructive"
                        onSelect={() => {
                          setRemoveErrorMessage(null);
                          setRemoveTarget(entity);
                        }}
                      >
                        <Trash2 aria-hidden="true" className="mr-2 h-4 w-4" />
                        <span>Remove Entity</span>
                      </DropdownMenuItem>
                    </>
                  ) : null}
                </DropdownMenuContent>
              </DropdownMenu>
            </div>
          );
        },
      },
    );

    return cols;
  }, [
    allOngoingSelected,
    canAdmin,
    canOperate,
    connectionId,
    handleStopEntity,
    handleSyncEntityNow,
    handleToggleEntityEnabled,
    handleToggleEntitySelection,
    handleToggleSelectGroup,
    isSyncingSelected,
    latestRunByEntityId,
    onNavigate,
    openOngoingSyncDialog,
    selectableOngoing,
    selectedEntityIds,
    someOngoingSelected,
    stopMutation.isPending,
    syncingEntityId,
  ]);

  if (detailQuery.isLoading) {
    return (
      <div className="space-y-4">
        <Skeleton className="h-12 rounded-lg" />
        <Skeleton className="h-64 rounded-lg" />
      </div>
    );
  }

  const health = detail?.health ?? null;
  const connBadge = conn
    ? resolveConnectionStatusBadge(conn.status, conn.lastTestStatus)
    : null;

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex items-center gap-2.5">
            {conn ? (
              <ConnectorIcon connectorType={conn.vendor} label={conn.name} size="sm" />
            ) : null}
            <span>{conn ? conn.name : `Connection ${connectionId}`}</span>
            {connBadge ? (
              <StatusBadge
                label={connBadge.label}
                tone={connBadge.tone}
              />
            ) : null}
          </span>
        }
        backButton={{
          label: 'Back to Connections',
          onClick: () => onNavigate({ to: '/connections', tab: 'active' }),
        }}
        actions={
          conn && canOperate ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={testMutation.isPending}
              onClick={() => void handleTest()}
              className="gap-1.5"
            >
              {testMutation.isPending ? (
                <Loader2 aria-hidden="true" className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <CheckCircle2 aria-hidden="true" className="h-3.5 w-3.5" />
              )}
              <span>Test Connection</span>
            </Button>
          ) : undefined
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem ?? mutationProblem}
        onRetry={() => {
          if (detailQuery.problem) {
            void detailQuery.refetch();
          } else {
            setBulkSyncProblem(null);
            clearMutationErrors();
          }
        }}
      />

      {detail && conn ? (
        <Tabs
          value={activeTab}
          onValueChange={(value) =>
            handleTabChange(
              value === 'entities'
                ? 'entities'
                : value === 'inbound-routes'
                  ? 'inbound-routes'
                  : 'connection',
            )
          }
        >
          <TabsList variant="underline">
            <TabsTrigger value="connection" variant="underline">
              Connection
            </TabsTrigger>
            <TabsTrigger value="entities" variant="underline">
              Entities ({entities.length})
            </TabsTrigger>
            <TabsTrigger value="inbound-routes" variant="underline" className="gap-1.5">
              <Webhook aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Inbound Routes</span>
            </TabsTrigger>
          </TabsList>

          <TabsContent value="connection" className="mt-5 space-y-6">
            <form onSubmit={(e) => void handleSaveConnection(e)} className="space-y-6">
              <FormSection
                title="Connection Settings"
                actions={
                  <div className="flex flex-wrap items-center gap-2">
                    {canOperate ? (
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        disabled={updateMutation.isPending}
                        onClick={() => void handleToggleConnectionStatus()}
                        className="gap-1.5"
                      >
                        <Power aria-hidden="true" className="h-3.5 w-3.5" />
                        <span>
                          {conn.status === ConnectionStatus.ACTIVE ? 'Deactivate' : 'Activate'}
                        </span>
                      </Button>
                    ) : null}
                    {canAdmin ? (
                      <Button
                        type="button"
                        variant="destructiveGhost"
                        size="sm"
                        disabled={deleteMutation.isPending}
                        onClick={() => setDeleteDialogOpen(true)}
                        className="gap-1.5"
                      >
                        <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
                        <span>Delete Connection</span>
                      </Button>
                    ) : null}
                  </div>
                }
                footer={
                  canOperate ? (
                    <Button
                      type="submit"
                      size="sm"
                      disabled={!connectionDirty || updateMutation.isPending}
                      className="gap-1.5"
                    >
                      <Save aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>{updateMutation.isPending ? 'Saving...' : 'Save Changes'}</span>
                    </Button>
                  ) : undefined
                }
              >
                <FormGrid>
                  <FormRow label="Connection Name" htmlFor="edit-conn-name" required>
                    <Input
                      id="edit-conn-name"
                      value={draftName}
                      disabled={!canOperate || updateMutation.isPending}
                      onChange={(e) => {
                        setDraftName(e.target.value);
                        setIsConnectionFormDirty(true);
                      }}
                      required
                    />
                  </FormRow>

                  <FormRow label={endpointMeta?.label ?? 'Endpoint URL'} htmlFor="edit-conn-url" required>
                    <Input
                      id="edit-conn-url"
                      type={endpointMeta?.inputType ?? 'url'}
                      placeholder={endpointMeta?.placeholder}
                      value={draftEndpointUrl}
                      disabled={!canOperate || updateMutation.isPending}
                      onChange={(e) => {
                        setDraftEndpointUrl(e.target.value);
                        setIsConnectionFormDirty(true);
                      }}
                      className="font-mono"
                      required
                    />
                  </FormRow>

                  <FormRow label="Auth Type" htmlFor="edit-conn-auth">
                    <Select
                      value={draftAuthType}
                      disabled={!canOperate || updateMutation.isPending}
                      onValueChange={(v) => {
                        const next = Object.values(ConnectionAuthType).find((item) => item === v);
                        if (next) {
                          setDraftAuthType(next);
                          setIsConnectionFormDirty(true);
                        }
                      }}
                    >
                      <SelectTrigger id="edit-conn-auth">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        {Object.values(ConnectionAuthType).map((val) => (
                          <SelectItem key={val} value={val}>
                            {val}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  </FormRow>

                  {requiresSecretRef ? (
                    <FormRow label="Secret Reference Key" htmlFor="edit-conn-secret">
                      <Input
                        id="edit-conn-secret"
                        value={draftSecretRef}
                        disabled={!canOperate || updateMutation.isPending}
                        onChange={(e) => {
                          setDraftSecretRef(e.target.value);
                          setIsConnectionFormDirty(true);
                        }}
                        placeholder="sap_isu_oauth"
                        className="font-mono"
                      />
                    </FormRow>
                  ) : null}

                  {requiresMtlsCert ? (
                    <FormRow label="mTLS Certificate Path" htmlFor="edit-conn-mtls">
                      <Input
                        id="edit-conn-mtls"
                        value={draftMtlsCertPath}
                        disabled={!canOperate || updateMutation.isPending}
                        onChange={(e) => {
                          setDraftMtlsCertPath(e.target.value);
                          setIsConnectionFormDirty(true);
                        }}
                        placeholder="client.crt"
                        className="font-mono"
                      />
                    </FormRow>
                  ) : null}
                </FormGrid>
              </FormSection>
            </form>

            <FormSection title="Metadata & Health">
              <ReadOnlyFieldGrid
                items={[
                  {
                    key: 'vendor',
                    label: 'Connector',
                    value: <span className="font-mono text-sm">{conn.vendor}</span>,
                  },
                  { key: 'category', label: 'Category', value: conn.category },
                  {
                    key: 'protocol',
                    label: 'Protocol',
                    value: <span className="font-mono text-sm">{conn.protocol}</span>,
                  },
                  {
                    key: 'slug',
                    label: 'Slug',
                    value: <span className="font-mono text-sm">{conn.slug}</span>,
                  },
                  {
                    key: 'lastTested',
                    label: 'Last Tested',
                    value: conn.lastTestedAtUtc ? (
                      <span
                        title={formatUtcTimestamp(conn.lastTestedAtUtc)}
                        className="font-mono text-sm tabular-nums"
                      >
                        {formatLocalTimestamp(conn.lastTestedAtUtc)}
                      </span>
                    ) : (
                      <span className="text-sm">Never</span>
                    ),
                  },
                  ...(health
                    ? [
                        {
                          key: 'certificate',
                          label: 'Client Certificate',
                          value: (
                            <StatusBadge
                              label={
                                health.certDaysRemaining !== null
                                  ? `${health.certStatus} (${health.certDaysRemaining}d)`
                                  : health.certStatus
                              }
                              tone={mapOpsStatusTone(health.certStatus)}
                            />
                          ),
                        },
                        {
                          key: 'circuit',
                          label: 'Circuit Breaker',
                          value: (
                            <StatusBadge
                              label={health.circuitState}
                              tone={mapCircuitBreakerTone(health.circuitState)}
                            />
                          ),
                        },
                      ]
                    : []),
                ]}
              />
            </FormSection>
          </TabsContent>

          <TabsContent value="entities" className="mt-5 space-y-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2.5">
                <h2 className="text-base font-semibold text-foreground">Entities</h2>
                {entitySummary.activeSyncCount > 0 ? (
                  <StatusBadge
                    tone={StatusTone.REPLAY}
                    label={`${entitySummary.activeSyncCount} Syncing`}
                  />
                ) : entitySummary.failedCount > 0 ? (
                  <StatusBadge
                    tone={StatusTone.CRITICAL}
                    label={`${entitySummary.failedCount} Failed`}
                  />
                ) : null}
              </div>

              <div className="flex flex-wrap items-center gap-2">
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

                {canOperate && supportsDiscovery ? (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled={discoverMutation.isPending}
                    onClick={() => void handleDiscover()}
                    className="gap-1.5"
                  >
                    <Compass aria-hidden="true" className="h-3.5 w-3.5" />
                    <span>Discover Entities</span>
                  </Button>
                ) : null}

                {canOperate ? (
                  <Button
                    type="button"
                    size="sm"
                    disabled={selectedEnabledCount === 0 || isSyncingSelected}
                    onClick={() => void handleSyncSelected()}
                    className="gap-1.5 shadow-xs"
                  >
                    <Play aria-hidden="true" className="h-3.5 w-3.5 fill-current" />
                    <span>Sync Selected ({selectedEnabledCount})</span>
                  </Button>
                ) : null}
              </div>
            </div>

            {entitySummary.total > 0 ? (
              <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
                <StatCard
                  title="Subscribed Entities"
                  value={entitySummary.total}
                  subtitle={`${entitySummary.enabledCount} active`}
                />
                <StatCard
                  title="Automated Syncs"
                  value={entitySummary.automatedCount}
                  subtitle="active"
                />
                <StatCard
                  title="Records Synced"
                  value={entitySummary.totalRecords.toLocaleString()}
                />
                <StatCard
                  title="Last Sync"
                  value={
                    entitySummary.latestSyncedIso
                      ? formatRelativeTime(entitySummary.latestSyncedIso)
                      : 'Never'
                  }
                  subtitle={
                    entitySummary.latestSyncedIso ? (
                      <span
                        title={formatUtcTimestamp(entitySummary.latestSyncedIso)}
                        className="font-mono text-[11px] tabular-nums"
                      >
                        {formatLocalTimestamp(entitySummary.latestSyncedIso)}
                      </span>
                    ) : undefined
                  }
                />
              </div>
            ) : null}

            <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
              <div className="relative w-full sm:w-80">
                <Search
                  aria-hidden="true"
                  className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
                />
                <Input
                  aria-label="Search subscribed entities"
                  value={entitySearch}
                  onChange={(e) => setEntitySearch(e.target.value)}
                  placeholder="Search entities or canonical type..."
                  className="pl-9"
                />
              </div>

              <span className="text-xs tabular-nums text-muted-foreground">
                {canOperate
                  ? `${selectedEnabledCount} of ${entities.length} selected`
                  : `${entities.length} subscribed ${entities.length === 1 ? 'entity' : 'entities'}`}
              </span>
            </div>

            {filteredEntities.length === 0 ? (
              <DataTable
                variant="grid"
                density="compact"
                maxHeight="320px"
                columns={ongoingEntityColumns}
                data={[]}
                getRowId={(e) => e.id}
                ariaLabel="Subscribed entities table"
                emptyIcon={<Database aria-hidden="true" className="h-6 w-6" />}
                emptyTitle={
                  entities.length > 0
                    ? 'No matching entities'
                    : supportsDiscovery
                      ? 'No entities subscribed yet'
                      : `${conn.protocol} connections do not use pull entity discovery`
                }
                emptyAction={
                  entities.length === 0 && canOperate && supportsDiscovery ? (
                    <Button
                      type="button"
                      size="sm"
                      onClick={() => void handleDiscover()}
                      className="gap-1.5"
                    >
                      <Compass aria-hidden="true" className="h-3.5 w-3.5" />
                      <span>Discover Entities</span>
                    </Button>
                  ) : undefined
                }
              />
            ) : (
              <div className="space-y-6">
                {pendingInitialEntities.length > 0 ? (
                  <section aria-labelledby="initial-sync-section-heading" className="space-y-2.5">
                    <div className="flex flex-wrap items-baseline justify-between gap-2">
                      <div>
                        <div className="flex items-center gap-2">
                          <h3
                            id="initial-sync-section-heading"
                            className="text-sm font-semibold text-foreground"
                          >
                            Initial Sync (Pending Backfill)
                          </h3>
                          <Badge variant="outline" className="font-mono text-xs tabular-nums">
                            {pendingInitialEntities.length}
                          </Badge>
                        </div>
                        <p className="mt-0.5 text-xs text-muted-foreground">
                          Run a one-time historical backfill first. Completed entities move
                          automatically to Ongoing Sync below.
                        </p>
                      </div>
                    </div>
                    <DataTable
                      variant="grid"
                      density="compact"
                      maxHeight="420px"
                      columns={initialEntityColumns}
                      data={pendingInitialEntities}
                      getRowId={(e) => e.id}
                      ariaLabel="Entities pending initial sync"
                      emptyTitle="No entities pending initial sync"
                      getRowClassName={(row) => (row.isEnabled ? undefined : 'opacity-70')}
                      onRowClick={(entity) =>
                        onNavigate({
                          to: '/connections/$connectionId/entities/$entityId',
                          connectionId,
                          entityId: entity.id,
                        })
                      }
                    />
                  </section>
                ) : null}

                {ongoingEntities.length > 0 ? (
                  <section aria-labelledby="ongoing-sync-section-heading" className="space-y-2.5">
                    <div className="flex flex-wrap items-baseline justify-between gap-2">
                      <div>
                        <div className="flex items-center gap-2">
                          <h3
                            id="ongoing-sync-section-heading"
                            className="text-sm font-semibold text-foreground"
                          >
                            Ongoing Sync (Active Entities)
                          </h3>
                          <Badge variant="outline" className="font-mono text-xs tabular-nums">
                            {ongoingEntities.length}
                          </Badge>
                        </div>
                        <p className="mt-0.5 text-xs text-muted-foreground">
                          Initial backfill complete. Click an entity to inspect per-interval sync
                          runs, or configure scheduled pulls and real-time webhooks.
                        </p>
                      </div>
                    </div>
                    <DataTable
                      variant="grid"
                      density="compact"
                      maxHeight="520px"
                      columns={ongoingEntityColumns}
                      data={ongoingEntities}
                      getRowId={(e) => e.id}
                      ariaLabel="Active entities ongoing sync"
                      emptyTitle="No active synced entities yet"
                      getRowClassName={(row) => (row.isEnabled ? undefined : 'opacity-70')}
                      onRowClick={(entity) =>
                        onNavigate({
                          to: '/connections/$connectionId/entities/$entityId',
                          connectionId,
                          entityId: entity.id,
                        })
                      }
                    />
                  </section>
                ) : null}
              </div>
            )}
          </TabsContent>

          <TabsContent value="inbound-routes" className="mt-5 space-y-6">
            <ConnectionInboundRoutesTab
              connectionId={conn.id}
              connectionSlug={conn.slug}
              connectionName={conn.name}
              entities={entities}
              canOperate={canOperate}
              canAdmin={canAdmin}
            />
          </TabsContent>
        </Tabs>
      ) : null}

      {/* Discover & Add Entities Drawer */}
      <Sheet
        open={discoverOpen}
        onOpenChange={(open) => {
          if (!open && !saveEntitiesMutation.isPending) {
            setDiscoverOpen(false);
          }
        }}
      >
        <SheetContent
          side="right"
          className="flex w-full flex-col gap-0 p-0 sm:max-w-xl"
          onEscapeKeyDown={(e) => {
            if (saveEntitiesMutation.isPending) e.preventDefault();
          }}
          onPointerDownOutside={(e) => {
            if (saveEntitiesMutation.isPending) e.preventDefault();
          }}
        >
          <SheetHeader className="border-b border-border px-6 py-4 pr-12 text-left">
            <div className="flex items-center justify-between gap-3">
              <div>
                <SheetTitle className="text-base">Discover &amp; Add Entities</SheetTitle>
                <SheetDescription className="text-xs">
                  Select upstream entities to subscribe and sync.
                </SheetDescription>
              </div>
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={discoverMutation.isPending}
                onClick={() => void handleDiscover()}
                className="shrink-0 gap-1.5"
              >
                <RefreshCw
                  aria-hidden="true"
                  className={`h-3.5 w-3.5 ${discoverMutation.isPending ? 'animate-spin' : ''}`}
                />
                <span>{discoverMutation.isPending ? 'Discovering...' : 'Refresh'}</span>
              </Button>
            </div>
          </SheetHeader>

          <div className="flex items-center justify-between gap-3 border-b border-border bg-muted/20 px-6 py-3">
            <div className="relative min-w-0 flex-1">
              <Search
                aria-hidden="true"
                className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
              />
              <Input
                aria-label="Search discovered entities"
                value={discoverSearch}
                onChange={(e) => setDiscoverSearch(e.target.value)}
                placeholder="Search entity name, canonical type, or primary key..."
                className="pl-9"
              />
            </div>
            {selectableVisibleDiscovered.length > 0 ? (
              <Button
                type="button"
                variant="ghost"
                size="sm"
                onClick={handleToggleAllDiscovered}
                className="shrink-0 text-muted-foreground hover:text-foreground"
              >
                {allDiscoveredVisibleSelected
                  ? 'Clear selection'
                  : `Select all (${selectableVisibleDiscovered.length})`}
              </Button>
            ) : null}
          </div>

          <div className="scrollbar-thin min-w-0 flex-1 space-y-2 overflow-y-auto px-6 py-4">
            <ApiProblemBanner
              problem={
                (discoverMutation.data && !discoverMutation.data.ok
                  ? discoverMutation.data.error
                  : null) ??
                (saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
                  ? saveEntitiesMutation.data.error
                  : null)
              }
            />
            {discoverMutation.isPending && discoveredItems.length === 0 ? (
              <div className="space-y-2 py-4">
                <Skeleton className="h-14 rounded-lg" />
                <Skeleton className="h-14 rounded-lg" />
              </div>
            ) : filteredDiscovered.length === 0 ? (
              <p className="py-8 text-center text-sm text-muted-foreground">No entities returned.</p>
            ) : (
              filteredDiscovered.map((item) => {
                const isSubscribed = item.alreadySelected;
                const isUnmapped = item.canonicalEntityType === null;
                const isDisabled = isSubscribed || isUnmapped || saveEntitiesMutation.isPending;
                const isChecked = !isUnmapped && (isSubscribed || selectedNames.has(item.name));
                return (
                  <label
                    key={item.name}
                    className={`flex min-w-0 items-start gap-3 rounded-lg border p-3.5 transition-colors ${
                      isSubscribed || isUnmapped
                        ? 'cursor-default border-border/60 bg-muted/20 opacity-75'
                        : isChecked
                          ? 'cursor-pointer border-primary/60 bg-primary/5'
                          : 'cursor-pointer border-border bg-card hover:bg-muted/30'
                    }`}
                  >
                    <Checkbox
                      checked={isChecked}
                      disabled={isDisabled}
                      onCheckedChange={() => {
                        if (!isSubscribed && !isUnmapped) handleToggleDiscovered(item.name);
                      }}
                      className="mt-0.5"
                    />
                    <div className="min-w-0 flex-1 space-y-1">
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <span className="font-mono text-sm font-semibold text-foreground">
                          {item.name}
                        </span>
                        <div className="flex items-center gap-1.5">
                          {item.canonicalEntityType ? (
                            <StatusBadge
                              tone={StatusTone.REPLAY}
                              label={item.canonicalEntityType}
                            />
                          ) : (
                            <StatusBadge tone={StatusTone.NEUTRAL} label="Not yet supported" />
                          )}
                          {isSubscribed ? (
                            <StatusBadge tone={StatusTone.HEALTHY} label="Subscribed" />
                          ) : null}
                        </div>
                      </div>
                      <div className="flex flex-wrap items-center gap-x-3 gap-y-0.5 text-xs text-muted-foreground">
                        {item.primaryKey ? (
                          <span className="font-mono">PK: {item.primaryKey}</span>
                        ) : null}
                        <span>{item.fields.length} fields</span>
                      </div>
                    </div>
                  </label>
                );
              })
            )}
          </div>

          <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3 sm:items-center sm:justify-between">
            <span className="text-xs tabular-nums text-muted-foreground">
              {availableDiscovered.length === 0 && discoveredItems.length > 0
                ? 'All discovered entities are subscribed'
                : `${selectedNames.size} selected of ${availableDiscovered.length} available`}
            </span>
            <div className="flex items-center gap-2">
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={saveEntitiesMutation.isPending}
                onClick={() => setDiscoverOpen(false)}
              >
                Cancel
              </Button>
              <Button
                type="button"
                size="sm"
                disabled={selectedNames.size === 0 || saveEntitiesMutation.isPending}
                onClick={() => void handleAddSelectedEntities()}
              >
                {saveEntitiesMutation.isPending
                  ? 'Subscribing...'
                  : `Add Selected (${selectedNames.size})`}
              </Button>
            </div>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      {/* Initial Sync Drawer (Phase 1: Historical Backfill) */}
      <Sheet
        open={initialSyncEntity !== null}
        onOpenChange={(open) => {
          if (!open && !isStartingInitialSync && !saveEntitiesMutation.isPending) {
            setInitialSyncEntity(null);
            setInitialSyncError(null);
          }
        }}
      >
        <SheetContent
          side="right"
          className="flex w-full flex-col gap-0 p-0 sm:max-w-xl"
          onEscapeKeyDown={(e) => {
            if (isStartingInitialSync || saveEntitiesMutation.isPending) e.preventDefault();
          }}
          onPointerDownOutside={(e) => {
            if (isStartingInitialSync || saveEntitiesMutation.isPending) e.preventDefault();
          }}
        >
          <SheetHeader className="border-b border-border px-6 py-4 pr-12 text-left">
            <SheetTitle>Initial Sync — {initialSyncEntity?.sourceEntityName}</SheetTitle>
            <SheetDescription>
              Choose how much historical data to backfill first. Once complete, this entity moves
              automatically to Ongoing Sync where you can configure schedules or webhooks.
            </SheetDescription>
          </SheetHeader>
          <div className="scrollbar-thin min-w-0 flex-1 space-y-5 overflow-y-auto px-6 py-5">
            <ApiProblemBanner
              problem={
                (saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
                  ? saveEntitiesMutation.data.error
                  : null) ??
                (syncMutation.data && !syncMutation.data.ok ? syncMutation.data.error : null)
              }
            />
            <fieldset className="min-w-0 space-y-2.5">
              <legend className="text-xs font-medium text-muted-foreground">
                Historical Backfill Window
              </legend>
              <RadioGroup
                value={initialSyncFrom}
                disabled={isStartingInitialSync || saveEntitiesMutation.isPending}
                onValueChange={(value) => {
                  const next = Object.values(SyncFromWindow).find((item) => item === value);
                  if (next) {
                    setInitialSyncFrom(next);
                    setInitialSyncError(null);
                  }
                }}
                className="space-y-2"
              >
                {INITIAL_SYNC_WINDOW_OPTIONS.map((opt) => {
                  const selected = initialSyncFrom === opt.value;
                  const radioId = `initial-sync-window-${opt.value}`;
                  return (
                    <label
                      key={opt.value}
                      htmlFor={radioId}
                      className={`flex min-w-0 cursor-pointer items-start gap-3 rounded-lg border p-3.5 transition-colors ${
                        selected
                          ? 'border-primary/60 bg-primary/5'
                          : 'border-border bg-card hover:bg-muted/30'
                      }`}
                    >
                      <RadioGroupItem id={radioId} value={opt.value} className="mt-0.5 shrink-0" />
                      <div className="min-w-0 flex-1">
                        <span className="block text-sm font-medium text-foreground">
                          {opt.label}
                        </span>
                        <span className="block text-xs text-muted-foreground">
                          {opt.description}
                        </span>
                      </div>
                    </label>
                  );
                })}
              </RadioGroup>
            </fieldset>

            {initialSyncFrom === SyncFromWindow.CUSTOM ? (
              <div className="space-y-1.5">
                <Label htmlFor="initial-sync-custom-utc">Start Date &amp; Time (UTC)</Label>
                <Input
                  id="initial-sync-custom-utc"
                  type="datetime-local"
                  className="font-mono"
                  value={initialSyncCustomUtc}
                  onChange={(e) => {
                    setInitialSyncCustomUtc(e.target.value);
                    setInitialSyncError(null);
                  }}
                />
                {initialSyncError ? (
                  <p className="text-xs font-medium text-destructive">{initialSyncError}</p>
                ) : null}
              </div>
            ) : null}
          </div>
          <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3">
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isStartingInitialSync || saveEntitiesMutation.isPending}
              onClick={() => setInitialSyncEntity(null)}
            >
              Cancel
            </Button>
            <Button
              type="button"
              size="sm"
              disabled={isStartingInitialSync || saveEntitiesMutation.isPending}
              onClick={() => void handleStartInitialSync()}
              className="gap-1.5"
            >
              {isStartingInitialSync ? (
                <Loader2 aria-hidden="true" className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <Play aria-hidden="true" className="h-3.5 w-3.5" />
              )}
              <span>{isStartingInitialSync ? 'Starting...' : 'Start Initial Sync'}</span>
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      {/* Ongoing Sync Drawer (Phase 2+: Scheduled Pull / Real-Time Webhook / Manual) */}
      <Sheet
        open={ongoingSyncEntity !== null}
        onOpenChange={(open) => {
          if (!open && !saveEntitiesMutation.isPending) {
            setOngoingSyncEntity(null);
            setOngoingSyncError(null);
          }
        }}
      >
        <SheetContent
          side="right"
          className="flex w-full flex-col gap-0 p-0 sm:max-w-xl"
          onEscapeKeyDown={(e) => {
            if (saveEntitiesMutation.isPending) e.preventDefault();
          }}
          onPointerDownOutside={(e) => {
            if (saveEntitiesMutation.isPending) e.preventDefault();
          }}
        >
          <SheetHeader className="border-b border-border px-6 py-4 pr-12 text-left">
            <SheetTitle>Ongoing Sync — {ongoingSyncEntity?.sourceEntityName}</SheetTitle>
            <SheetDescription>
              Choose how new and updated records stay in sync after the initial backfill.
            </SheetDescription>
          </SheetHeader>
          <div className="scrollbar-thin min-w-0 flex-1 space-y-5 overflow-y-auto px-6 py-5">
            <ApiProblemBanner
              problem={
                saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
                  ? saveEntitiesMutation.data.error
                  : null
              }
            />
            <fieldset className="min-w-0 space-y-3">
              <legend className="text-xs font-medium text-muted-foreground">Delivery Mode</legend>

              <RadioGroup
                value={ongoingSyncMode}
                disabled={saveEntitiesMutation.isPending}
                onValueChange={(value) => {
                  const next = Object.values(SyncMode).find((item) => item === value);
                  if (next) {
                    setOngoingSyncMode(next);
                    setOngoingSyncError(null);
                  }
                }}
                className="space-y-3"
              >
                {/* Scheduled Pull */}
                <div
                  className={`min-w-0 overflow-hidden rounded-lg border p-4 transition-colors ${
                    ongoingSyncMode === SyncMode.SCHEDULED
                      ? 'border-primary/60 bg-primary/5'
                      : 'border-border bg-card hover:bg-muted/30'
                  }`}
                >
                  <label
                    htmlFor="ongoing-sync-mode-scheduled"
                    className="flex min-w-0 cursor-pointer items-start gap-3"
                  >
                    <RadioGroupItem
                      id="ongoing-sync-mode-scheduled"
                      value={SyncMode.SCHEDULED}
                      className="mt-0.5 shrink-0"
                    />
                    <div className="min-w-0 flex-1">
                      <span className="block text-sm font-medium text-foreground">
                        Scheduled Pull
                      </span>
                      <span className="block text-xs text-muted-foreground">
                        Automatically fetch incremental changes on a preset interval, custom
                        interval, or 5-field UTC cron schedule.
                      </span>
                    </div>
                  </label>
                  {ongoingSyncMode === SyncMode.SCHEDULED ? (
                    <div className="mt-4 min-w-0 border-t border-border/60 pt-4 pl-6">
                      <SyncSchedulePicker
                        idPrefix="ongoing-drawer-schedule"
                        draft={ongoingScheduleDraft}
                        disabled={saveEntitiesMutation.isPending}
                        error={ongoingSyncMode === SyncMode.SCHEDULED ? ongoingSyncError : null}
                        onChange={(next) => {
                          setOngoingScheduleDraft(next);
                          setOngoingSyncError(null);
                        }}
                      />
                    </div>
                  ) : null}
                </div>

                {/* Real-Time Webhook */}
                <div
                  className={`min-w-0 overflow-hidden rounded-lg border p-4 transition-colors ${
                    ongoingSyncMode === SyncMode.WEBHOOK
                      ? 'border-primary/60 bg-primary/5'
                      : 'border-border bg-card hover:bg-muted/30'
                  }`}
                >
                  <label
                    htmlFor="ongoing-sync-mode-webhook"
                    className="flex min-w-0 cursor-pointer items-start gap-3"
                  >
                    <RadioGroupItem
                      id="ongoing-sync-mode-webhook"
                      value={SyncMode.WEBHOOK}
                      className="mt-0.5 shrink-0"
                    />
                    <div className="min-w-0 flex-1">
                      <span className="block text-sm font-medium text-foreground">
                        Real-Time Webhook
                      </span>
                      <span className="block text-xs text-muted-foreground">
                        Receive instant HMAC-signed push updates when upstream records change.
                      </span>
                    </div>
                  </label>
                  {ongoingSyncMode === SyncMode.WEBHOOK ? (
                    <div className="mt-4 min-w-0 space-y-2 border-t border-border/60 pt-4 pl-6">
                      <p className="text-xs text-muted-foreground">
                        Delivered via your Unified Inbound Webhook Endpoint (
                        <code className="font-mono text-foreground">
                          /api/v1/ingress/&lt;slug&gt;
                        </code>
                        ) with a <span className="font-medium text-foreground">DATA</span> route
                        targeting this entity.
                      </p>
                      {ongoingSyncError ? (
                        <p className="text-xs font-medium text-destructive">{ongoingSyncError}</p>
                      ) : null}
                    </div>
                  ) : null}
                </div>

                {/* Manual Only */}
                <label
                  htmlFor="ongoing-sync-mode-manual"
                  className={`flex min-w-0 cursor-pointer items-start gap-3 rounded-lg border p-4 transition-colors ${
                    ongoingSyncMode === SyncMode.MANUAL
                      ? 'border-primary/60 bg-primary/5'
                      : 'border-border bg-card hover:bg-muted/30'
                  }`}
                >
                  <RadioGroupItem
                    id="ongoing-sync-mode-manual"
                    value={SyncMode.MANUAL}
                    className="mt-0.5 shrink-0"
                  />
                  <div className="min-w-0 flex-1">
                    <span className="block text-sm font-medium text-foreground">Manual Only</span>
                    <span className="block text-xs text-muted-foreground">
                      No automatic background sync. Trigger incremental syncs manually when needed.
                    </span>
                  </div>
                </label>
              </RadioGroup>
            </fieldset>
          </div>
          <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3">
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={saveEntitiesMutation.isPending}
              onClick={() => setOngoingSyncEntity(null)}
            >
              Cancel
            </Button>
            <Button
              type="button"
              size="sm"
              disabled={saveEntitiesMutation.isPending}
              onClick={() => void handleSaveOngoingSync()}
            >
              {saveEntitiesMutation.isPending ? 'Saving...' : 'Save Ongoing Sync'}
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      <AuditedActionDialog
        open={resetTarget !== null}
        onOpenChange={(open) => {
          if (!open) setResetTarget(null);
        }}
        title="Reset & Re-backfill"
        description={
          resetTarget
            ? `Clearing the watermark for ${resetTarget.sourceEntityName} resets it to unsynced so you can run a fresh Initial Sync.`
            : ''
        }
        targetLabel="Entity"
        targetId={resetTarget?.sourceEntityName ?? ''}
        confirmLabel="Confirm Reset"
        isPending={resetMutation.isPending}
        problem={resetMutation.data && !resetMutation.data.ok ? resetMutation.data.error : null}
        onConfirm={handleConfirmReset}
      />

      <ConfirmActionDialog
        open={removeTarget !== null}
        onOpenChange={(open) => {
          if (!open) {
            setRemoveErrorMessage(null);
            setRemoveTarget(null);
          }
        }}
        title="Remove Entity"
        description={
          <>
            Remove{' '}
            <span className="font-semibold text-foreground">{removeTarget?.sourceEntityName}</span>{' '}
            from this connection? Historical synced records remain preserved.
          </>
        }
        confirmLabel="Remove Entity"
        pendingLabel="Removing..."
        isPending={removeEntityMutation.isPending}
        errorMessage={removeErrorMessage}
        onConfirm={() => void handleConfirmRemoveEntity()}
      />

      <ConfirmActionDialog
        open={deleteDialogOpen}
        onOpenChange={(open) => {
          if (!open) deleteMutation.reset();
          setDeleteDialogOpen(open);
        }}
        title="Delete Connection"
        description={
          <>
            Are you sure you want to delete{' '}
            <span className="font-semibold text-foreground">{conn?.name}</span>? Historical entities
            and synced data remain preserved.
          </>
        }
        confirmLabel="Delete Connection"
        pendingLabel="Deleting..."
        isPending={deleteMutation.isPending}
        errorMessage={
          deleteMutation.data && !deleteMutation.data.ok
            ? deleteMutation.data.error.message || 'Failed to delete connection.'
            : null
        }
        onConfirm={() => void handleConfirmDelete()}
      />
    </div>
  );
}
