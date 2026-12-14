import {
  type ApiProblem,
  Button,
  Checkbox,
  ConfirmActionDialog,
  CopyableCodeCell,
  DataTable,
  DataTableColumnHeader,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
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
  StatusBadge,
  StatusTone,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import {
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
} from 'lucide-react';
import React, { useCallback, useEffect, useMemo, useState } from 'react';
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
  canExecuteReplay,
  canOperateCockpit,
  ConnectionAuthType,
  type ConnectionAuthTypeValue,
  type ConnectionEntityConfig,
  ConnectionStatus,
  type DiscoveredEntity,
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
  type ConnectionDetailTab,
  ConnectorIcon,
  mapCircuitBreakerTone,
  mapOpsStatusTone,
  ReadOnlyFieldGrid,
  resolveConnectionStatusBadge,
} from '../shared';

export interface ConnectionDetailPageProps {
  readonly connectionId: string;
  readonly initialTab?: ConnectionDetailTab;
  readonly onNavigate: CockpitNavigateFn;
}

const UNIFIED_SCHEDULE_OPTIONS: readonly { readonly value: string; readonly label: string }[] = [
  { value: 'manual', label: 'Manual' },
  { value: '5m', label: 'Every 5m' },
  { value: '15m', label: 'Every 15m' },
  { value: '1h', label: 'Hourly' },
  { value: '6h', label: 'Every 6h' },
  { value: '24h', label: 'Daily' },
  { value: 'webhook', label: 'Webhook' },
];

function resolveUnifiedScheduleValue(entity: ConnectionEntityConfig): string {
  if (entity.syncMode === SyncMode.WEBHOOK) return 'webhook';
  if (entity.syncMode === SyncMode.SCHEDULED) return entity.scheduleInterval ?? '15m';
  return 'manual';
}

function computeNextSyncLabel(entity: ConnectionEntityConfig): string | null {
  if (!entity.isEnabled || entity.syncMode !== SyncMode.SCHEDULED || !entity.scheduleInterval) {
    return null;
  }
  const intervalMsMap: Record<string, number> = {
    '5m': 5 * 60_000,
    '15m': 15 * 60_000,
    '1h': 60 * 60_000,
    '6h': 6 * 60 * 60_000,
    '24h': 24 * 60 * 60_000,
  };
  const stepMs = intervalMsMap[entity.scheduleInterval];
  if (!stepMs) return null;
  const anchorMs = entity.lastSyncedAtUtc ? Date.parse(entity.lastSyncedAtUtc) : Date.now();
  if (Number.isNaN(anchorMs)) return null;
  const nextIso = new Date(anchorMs + stepMs).toISOString();
  return `Next ${formatRelativeTime(nextIso)}`;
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

  // Entities tab state
  const [entitySearch, setEntitySearch] = useState('');
  const [selectedEntityIds, setSelectedEntityIds] = useState<ReadonlySet<string>>(new Set());
  const [isSyncingSelected, setIsSyncingSelected] = useState(false);

  const [discoverOpen, setDiscoverOpen] = useState(false);
  const [discoverSearch, setDiscoverSearch] = useState('');
  const [discoveredItems, setDiscoveredItems] = useState<readonly DiscoveredEntity[]>([]);
  const [selectedNames, setSelectedNames] = useState<ReadonlySet<string>>(new Set());

  const [webhookDialogEntity, setWebhookDialogEntity] = useState<ConnectionEntityConfig | null>(
    null,
  );
  const [webhookSecretInput, setWebhookSecretInput] = useState('');
  const [webhookSecretError, setWebhookSecretError] = useState<string | null>(null);
  const [customSyncFromEntity, setCustomSyncFromEntity] = useState<ConnectionEntityConfig | null>(
    null,
  );
  const [customSyncFromInput, setCustomSyncFromInput] = useState('');
  const [customSyncFromError, setCustomSyncFromError] = useState<string | null>(null);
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

  useEffect(() => {
    if (!conn) return;
    setDraftName(conn.name);
    setDraftEndpointUrl(conn.endpointUrl);
    setDraftAuthType(conn.authType);
    setDraftSecretRef(conn.secretRef ?? '');
    setDraftMtlsCertPath(conn.mtlsCertPath ?? '');
  }, [conn]);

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

  const requiresSecretRef =
    draftAuthType === ConnectionAuthType.OAUTH2_CC ||
    draftAuthType === ConnectionAuthType.API_KEY ||
    draftAuthType === ConnectionAuthType.HMAC;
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
    let scheduledCount = 0;
    let totalRecords = 0;
    let activeSyncCount = 0;
    let failedCount = 0;
    let latestSyncedIso: string | null = null;
    let latestSyncedMs = 0;

    for (const entity of entities) {
      if (entity.isEnabled) enabledCount += 1;
      if (entity.isEnabled && entity.syncMode === SyncMode.SCHEDULED) {
        scheduledCount += 1;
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
      scheduledCount,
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

  const selectableVisible = useMemo(
    () => filteredEntities.filter((e) => e.isEnabled),
    [filteredEntities],
  );

  const selectedEnabledCount = useMemo(
    () => entities.filter((e) => e.isEnabled && selectedEntityIds.has(e.id)).length,
    [entities, selectedEntityIds],
  );

  const allVisibleSelected =
    selectableVisible.length > 0 && selectableVisible.every((e) => selectedEntityIds.has(e.id));
  const someVisibleSelected =
    selectableVisible.some((e) => selectedEntityIds.has(e.id)) && !allVisibleSelected;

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

  const clearMutationErrors = useCallback((): void => {
    updateMutation.reset();
    testMutation.reset();
    discoverMutation.reset();
    saveEntitiesMutation.reset();
    syncMutation.reset();
    stopMutation.reset();
    resetMutation.reset();
    removeEntityMutation.reset();
    deleteMutation.reset();
  }, [
    deleteMutation,
    discoverMutation,
    removeEntityMutation,
    resetMutation,
    saveEntitiesMutation,
    stopMutation,
    syncMutation,
    testMutation,
    updateMutation,
  ]);

  const handleSaveConnection = async (event: React.FormEvent<HTMLFormElement>): Promise<void> => {
    event.preventDefault();
    if (!conn) return;
    clearMutationErrors();
    await updateMutation.mutateAsync({
      connectionId: conn.id,
      name: draftName.trim(),
      endpointUrl: draftEndpointUrl.trim(),
      authType: draftAuthType,
      secretRef: requiresSecretRef ? draftSecretRef.trim() || null : null,
      mtlsCertPath: requiresMtlsCert ? draftMtlsCertPath.trim() || null : null,
    });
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

  const handleToggleSelectAll = useCallback((): void => {
    setSelectedEntityIds((prev) => {
      const next = new Set(prev);
      if (allVisibleSelected) {
        for (const entity of selectableVisible) {
          next.delete(entity.id);
        }
      } else {
        for (const entity of selectableVisible) {
          next.add(entity.id);
        }
      }
      return next;
    });
  }, [allVisibleSelected, selectableVisible]);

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
        webhookSecretRef: null,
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

  const handleEntityPolicyChange = useCallback(
    (
      entity: ConnectionEntityConfig,
      patch: {
        readonly isEnabled?: boolean;
        readonly syncMode?: SyncModeValue;
        readonly syncStrategy?: SyncStrategyValue;
        readonly syncFrom?: SyncFromWindowValue;
        readonly syncFromAtUtc?: string | null;
        readonly scheduleInterval?: string | null;
        readonly webhookSecretRef?: string | null;
      },
    ): void => {
      const nextMode = patch.syncMode ?? entity.syncMode;
      const nextWebhookSecret =
        patch.webhookSecretRef !== undefined ? patch.webhookSecretRef : entity.webhookSecretRef;
      const nextSyncFrom = patch.syncFrom ?? entity.syncFrom;
      const nextSyncFromAtUtc =
        patch.syncFromAtUtc !== undefined ? patch.syncFromAtUtc : entity.syncFromAtUtc;

      if (nextMode === SyncMode.WEBHOOK && (!nextWebhookSecret || !nextWebhookSecret.trim())) {
        setWebhookDialogEntity(entity);
        setWebhookSecretInput(entity.webhookSecretRef ?? '');
        setWebhookSecretError(null);
        return;
      }

      if (nextSyncFrom === SyncFromWindow.CUSTOM && !nextSyncFromAtUtc) {
        setCustomSyncFromEntity(entity);
        setCustomSyncFromInput(entity.syncFromAtUtc ? entity.syncFromAtUtc.slice(0, 16) : '');
        setCustomSyncFromError(null);
        return;
      }

      const nextInterval =
        nextMode === SyncMode.SCHEDULED
          ? (patch.scheduleInterval ?? entity.scheduleInterval ?? '15m')
          : null;
      clearMutationErrors();
      saveEntitiesMutation.mutate(
        {
          connectionId,
          entities: [
            {
              sourceEntityName: entity.sourceEntityName,
              canonicalEntityType: entity.canonicalEntityType,
              isEnabled: patch.isEnabled ?? entity.isEnabled,
              syncMode: nextMode,
              syncStrategy: patch.syncStrategy ?? entity.syncStrategy,
              syncFrom: nextSyncFrom,
              syncFromAtUtc: nextSyncFrom === SyncFromWindow.CUSTOM ? nextSyncFromAtUtc : null,
              scheduleInterval: nextInterval,
              webhookSecretRef:
                nextMode === SyncMode.WEBHOOK && nextWebhookSecret
                  ? nextWebhookSecret.trim()
                  : null,
              entitySchema: entity.entitySchema,
            },
          ],
        },
        {
          onSuccess: (res) => {
            if (res.ok) {
              setWebhookDialogEntity(null);
              setCustomSyncFromEntity(null);
            }
          },
        },
      );
    },
    [clearMutationErrors, connectionId, saveEntitiesMutation],
  );

  const handleSaveCustomSyncFromDialog = (): void => {
    if (!customSyncFromEntity) return;
    const parsedMs = customSyncFromInput ? Date.parse(`${customSyncFromInput}:00Z`) : Number.NaN;
    if (!customSyncFromInput || Number.isNaN(parsedMs)) {
      setCustomSyncFromError('Select a valid UTC start date and time.');
      return;
    }
    setCustomSyncFromError(null);
    handleEntityPolicyChange(customSyncFromEntity, {
      syncFrom: SyncFromWindow.CUSTOM,
      syncFromAtUtc: new Date(parsedMs).toISOString(),
    });
  };

  const handleSaveWebhookDialog = (): void => {
    if (!webhookDialogEntity) return;
    const trimmed = webhookSecretInput.trim();
    if (!trimmed) {
      setWebhookSecretError('Enter a signing secret reference key.');
      return;
    }
    setWebhookSecretError(null);
    handleEntityPolicyChange(webhookDialogEntity, {
      syncMode: SyncMode.WEBHOOK,
      webhookSecretRef: trimmed,
    });
  };

  const handleSyncEntityNow = useCallback(
    async (
      entity: ConnectionEntityConfig,
      strategyOverride?: SyncStrategyValue,
    ): Promise<void> => {
      clearMutationErrors();
      setSyncingEntityId(entity.id);
      try {
        await syncMutation.mutateAsync({
          connectionId,
          entityId: entity.id,
          syncStrategy: strategyOverride,
        });
      } finally {
        setSyncingEntityId(null);
      }
    },
    [clearMutationErrors, connectionId, syncMutation],
  );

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

  const entityColumns = useMemo<ColumnDef<ConnectionEntityConfig>[]>(() => {
    const cols: ColumnDef<ConnectionEntityConfig>[] = [];

    if (canOperate) {
      cols.push({
        id: 'select',
        size: 40,
        meta: { stopRowClick: true },
        header: () => (
          <Checkbox
            checked={allVisibleSelected ? true : someVisibleSelected ? 'indeterminate' : false}
            onCheckedChange={handleToggleSelectAll}
            aria-label="Select all entities"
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
        id: 'syncStrategy',
        header: 'Sync Mode',
        meta: { stopRowClick: true },
        cell: ({ row }) => {
          const entity = row.original;
          return (
            <Select
              value={entity.syncStrategy}
              disabled={!canOperate || saveEntitiesMutation.isPending}
              onValueChange={(value) => {
                const next = Object.values(SyncStrategy).find((item) => item === value);
                if (next) {
                  handleEntityPolicyChange(entity, { syncStrategy: next });
                }
              }}
            >
              <SelectTrigger
                aria-label={`Sync strategy for ${entity.sourceEntityName}`}
                className="h-7 w-[108px] text-xs"
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={SyncStrategy.INCREMENTAL}>Incremental</SelectItem>
                <SelectItem value={SyncStrategy.FULL_REFRESH}>Full Refresh</SelectItem>
              </SelectContent>
            </Select>
          );
        },
      },
      {
        id: 'syncFrom',
        header: 'Sync From',
        meta: { stopRowClick: true },
        cell: ({ row }) => {
          const entity = row.original;
          return (
            <Select
              value={entity.syncFrom}
              disabled={!canOperate || saveEntitiesMutation.isPending}
              onValueChange={(value) => {
                const next = Object.values(SyncFromWindow).find((item) => item === value);
                if (next) {
                  handleEntityPolicyChange(entity, { syncFrom: next });
                }
              }}
            >
              <SelectTrigger
                aria-label={`Sync window for ${entity.sourceEntityName}`}
                className="h-7 w-[104px] text-xs"
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={SyncFromWindow.ALL}>All Time</SelectItem>
                <SelectItem value={SyncFromWindow.LAST_30D}>Last 30d</SelectItem>
                <SelectItem value={SyncFromWindow.LAST_7D}>Last 7d</SelectItem>
                <SelectItem value={SyncFromWindow.LAST_24H}>Last 24h</SelectItem>
                <SelectItem value={SyncFromWindow.CUSTOM}>Custom</SelectItem>
              </SelectContent>
            </Select>
          );
        },
      },
      {
        accessorKey: 'syncMode',
        header: 'Schedule',
        meta: { stopRowClick: true },
        cell: ({ row }) => {
          const entity = row.original;
          const nextSyncLabel = computeNextSyncLabel(entity);
          const scheduleVal = resolveUnifiedScheduleValue(entity);
          return (
            <div className="flex items-center gap-1">
              <Select
                value={scheduleVal}
                disabled={!canOperate || saveEntitiesMutation.isPending}
                onValueChange={(value) => {
                  if (value === 'manual') {
                    handleEntityPolicyChange(entity, {
                      syncMode: SyncMode.MANUAL,
                      scheduleInterval: null,
                    });
                  } else if (value === 'webhook') {
                    handleEntityPolicyChange(entity, {
                      syncMode: SyncMode.WEBHOOK,
                    });
                  } else {
                    handleEntityPolicyChange(entity, {
                      syncMode: SyncMode.SCHEDULED,
                      scheduleInterval: value,
                    });
                  }
                }}
              >
                <SelectTrigger
                  aria-label={`Schedule mode for ${entity.sourceEntityName}`}
                  title={nextSyncLabel ?? undefined}
                  className="h-7 w-[98px] text-xs"
                >
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {UNIFIED_SCHEDULE_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>

              {entity.syncMode === SyncMode.WEBHOOK ? (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  aria-label={`Webhook settings for ${entity.sourceEntityName}`}
                  title="Webhook signing secret"
                  className="h-7 w-7 shrink-0 p-0"
                  onClick={() => {
                    setWebhookDialogEntity(entity);
                    setWebhookSecretInput(entity.webhookSecretRef ?? '');
                    setWebhookSecretError(null);
                  }}
                >
                  <Settings2 aria-hidden="true" className="h-3.5 w-3.5" />
                </Button>
              ) : null}
            </div>
          );
        },
      },
      {
        id: 'status',
        header: 'Status',
        cell: ({ row }) => {
          const entity = row.original;
          const latestRun = latestRunByEntityId.get(entity.id);
          const isSyncing =
            syncingEntityId === entity.id ||
            latestRun?.status === SyncRunStatus.RUNNING ||
            latestRun?.status === SyncRunStatus.QUEUED;

          let badge: React.JSX.Element;
          if (!entity.isEnabled) {
            badge = <StatusBadge label="PAUSED" tone={StatusTone.NEUTRAL} />;
          } else if (isSyncing) {
            badge = <StatusBadge label="SYNCING" tone={StatusTone.REPLAY} />;
          } else if (latestRun?.status === SyncRunStatus.FAILED) {
            badge = <StatusBadge label="FAILED" tone={StatusTone.CRITICAL} />;
          } else if (latestRun?.status === SyncRunStatus.PARTIAL) {
            badge = <StatusBadge label="PARTIAL" tone={StatusTone.WARNING} />;
          } else if (latestRun?.status === SyncRunStatus.CANCELED) {
            badge = <StatusBadge label="STOPPED" tone={StatusTone.NEUTRAL} />;
          } else if (latestRun?.status === SyncRunStatus.COMPLETED || entity.lastSyncedAtUtc) {
            badge = <StatusBadge label="SUCCEEDED" tone={StatusTone.HEALTHY} />;
          } else {
            badge = <StatusBadge label="READY" tone={StatusTone.NEUTRAL} />;
          }

          const statusTooltip =
            latestRun?.status === SyncRunStatus.FAILED && latestRun.errorDetail
              ? latestRun.errorDetail
              : entity.lastSyncedAtUtc
                ? `Synced ${formatRelativeTime(entity.lastSyncedAtUtc)} (${formatUtcTimestamp(entity.lastSyncedAtUtc)})`
                : 'Never synced';

          return <div title={statusTooltip}>{badge}</div>;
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
        id: 'actions',
        header: 'Actions',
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
              {canOperate ? (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={isSyncing || !entity.isEnabled || isSyncingSelected}
                  onClick={() => void handleSyncEntityNow(entity)}
                  className="h-7 gap-1 px-2.5 text-xs"
                >
                  {isSyncing ? (
                    <Loader2 aria-hidden="true" className="h-3 w-3 animate-spin" />
                  ) : (
                    <Play aria-hidden="true" className="h-3 w-3" />
                  )}
                  <span>{isSyncing ? 'Syncing' : 'Sync'}</span>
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
                <DropdownMenuContent align="end" className="w-52">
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
                    <span>Inspect Entity</span>
                  </DropdownMenuItem>
                  {canOperate ? (
                    <DropdownMenuItem
                      disabled={!entity.isEnabled || isSyncing}
                      onSelect={() => void handleSyncEntityNow(entity, SyncStrategy.FULL_REFRESH)}
                    >
                      <RefreshCw aria-hidden="true" className="mr-2 h-4 w-4" />
                      <span>Run Full Refresh</span>
                    </DropdownMenuItem>
                  ) : null}
                  {canOperate ? (
                    <DropdownMenuItem
                      onSelect={() =>
                        handleEntityPolicyChange(entity, { isEnabled: !entity.isEnabled })
                      }
                    >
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
                  {canOperate && entity.syncMode === SyncMode.WEBHOOK ? (
                    <DropdownMenuItem
                      onSelect={() => {
                        setWebhookDialogEntity(entity);
                        setWebhookSecretInput(entity.webhookSecretRef ?? '');
                        setWebhookSecretError(null);
                      }}
                    >
                      <Settings2 aria-hidden="true" className="mr-2 h-4 w-4" />
                      <span>Webhook Settings</span>
                    </DropdownMenuItem>
                  ) : null}
                  {canAdmin ? (
                    <>
                      <DropdownMenuSeparator />
                      <DropdownMenuItem onSelect={() => setResetTarget(entity)}>
                        <RotateCcw aria-hidden="true" className="mr-2 h-4 w-4" />
                        <span>Reset Checkpoint</span>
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
    allVisibleSelected,
    canAdmin,
    canOperate,
    connectionId,
    handleEntityPolicyChange,
    handleStopEntity,
    handleSyncEntityNow,
    handleToggleEntitySelection,
    handleToggleSelectAll,
    isSyncingSelected,
    latestRunByEntityId,
    onNavigate,
    saveEntitiesMutation.isPending,
    selectedEntityIds,
    someVisibleSelected,
    stopMutation.isPending,
    syncingEntityId,
  ]);

  if (detailQuery.isLoading) {
    return (
      <div className="space-y-4">
        <Skeleton className="h-12 rounded-xl" />
        <Skeleton className="h-64 rounded-xl" />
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
            handleTabChange(value === 'entities' ? 'entities' : 'connection')
          }
        >
          <TabsList variant="underline">
            <TabsTrigger value="connection" variant="underline">
              Connection
            </TabsTrigger>
            <TabsTrigger value="entities" variant="underline">
              Entities ({entities.length})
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
                      onChange={(e) => setDraftName(e.target.value)}
                      required
                    />
                  </FormRow>

                  <FormRow label="Endpoint URL" htmlFor="edit-conn-url" required>
                    <Input
                      id="edit-conn-url"
                      type="url"
                      value={draftEndpointUrl}
                      disabled={!canOperate || updateMutation.isPending}
                      onChange={(e) => setDraftEndpointUrl(e.target.value)}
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
                        if (next) setDraftAuthType(next);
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
                        onChange={(e) => setDraftSecretRef(e.target.value)}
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
                        onChange={(e) => setDraftMtlsCertPath(e.target.value)}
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
                    value: (
                      <span className="text-sm">
                        {conn.lastTestedAtUtc ? formatRelativeTime(conn.lastTestedAtUtc) : 'Never'}
                      </span>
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

                {canOperate ? (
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
                <div className="rounded-xl border border-border bg-card px-4 py-3">
                  <span className="block text-xs text-muted-foreground">Subscribed Entities</span>
                  <div className="mt-1 flex items-baseline gap-1.5">
                    <span className="text-lg font-semibold tabular-nums text-foreground">
                      {entitySummary.total}
                    </span>
                    <span className="text-xs text-muted-foreground">
                      ({entitySummary.enabledCount} active)
                    </span>
                  </div>
                </div>
                <div className="rounded-xl border border-border bg-card px-4 py-3">
                  <span className="block text-xs text-muted-foreground">Active Schedules</span>
                  <div className="mt-1 flex items-baseline gap-1.5">
                    <span className="text-lg font-semibold tabular-nums text-foreground">
                      {entitySummary.scheduledCount}
                    </span>
                    <span className="text-xs text-muted-foreground">scheduled</span>
                  </div>
                </div>
                <div className="rounded-xl border border-border bg-card px-4 py-3">
                  <span className="block text-xs text-muted-foreground">Records Synced</span>
                  <span className="mt-1 block text-lg font-semibold tabular-nums text-foreground">
                    {entitySummary.totalRecords.toLocaleString()}
                  </span>
                </div>
                <div className="rounded-xl border border-border bg-card px-4 py-3">
                  <span className="block text-xs text-muted-foreground">Last Sync</span>
                  <span className="mt-1 block text-lg font-semibold text-foreground">
                    {entitySummary.latestSyncedIso
                      ? formatRelativeTime(entitySummary.latestSyncedIso)
                      : 'Never'}
                  </span>
                </div>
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

            <DataTable
              variant="grid"
              density="compact"
              maxHeight="560px"
              columns={entityColumns}
              data={filteredEntities}
              getRowId={(e) => e.id}
              ariaLabel="Subscribed entities table"
              getRowClassName={(row) => (row.isEnabled ? undefined : 'opacity-70')}
              onRowClick={(entity) =>
                onNavigate({
                  to: '/connections/$connectionId/entities/$entityId',
                  connectionId,
                  entityId: entity.id,
                })
              }
              emptyIcon={<Database aria-hidden="true" className="h-6 w-6" />}
              emptyTitle={
                entities.length > 0 ? 'No matching entities' : 'No entities subscribed yet'
              }
              emptyAction={
                entities.length === 0 && canOperate ? (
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
          </TabsContent>
        </Tabs>
      ) : null}

      {/* Discover & Add Entities Dialog */}
      <Dialog open={discoverOpen} onOpenChange={setDiscoverOpen}>
        <DialogContent className="flex max-h-[85vh] w-full flex-col gap-0 p-0 sm:max-w-2xl">
          <DialogHeader className="border-b border-border px-6 py-4 pr-12">
            <div className="flex items-center justify-between gap-3">
              <div>
                <DialogTitle className="text-base">Discover &amp; Add Entities</DialogTitle>
                <DialogDescription className="text-xs">
                  Select upstream entities to subscribe and sync.
                </DialogDescription>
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
          </DialogHeader>

          <div className="flex items-center justify-between gap-3 border-b border-border bg-muted/20 px-6 py-3">
            <div className="relative flex-1">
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

          <div className="scrollbar-thin flex-1 space-y-2 overflow-y-auto px-6 py-4">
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
                    className={`flex items-start gap-3 rounded-lg border p-3.5 transition-colors ${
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

          <DialogFooter className="border-t border-border bg-muted/20 px-6 py-3 sm:items-center sm:justify-between">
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
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Webhook Settings Modal */}
      <Dialog
        open={webhookDialogEntity !== null}
        onOpenChange={(open) => {
          if (!open) {
            setWebhookDialogEntity(null);
            setWebhookSecretError(null);
          }
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>Webhook Settings</DialogTitle>
            <DialogDescription>
              Configure inbound push delivery for{' '}
              <span className="font-mono font-semibold text-foreground">
                {webhookDialogEntity?.sourceEntityName}
              </span>
              .
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-4 py-2">
            <ApiProblemBanner
              problem={
                saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
                  ? saveEntitiesMutation.data.error
                  : null
              }
            />
            <div className="space-y-1.5">
              <Label htmlFor="webhook-secret-ref">Signing Secret Reference</Label>
              <Input
                id="webhook-secret-ref"
                className="font-mono"
                placeholder="webhook_signing_key"
                value={webhookSecretInput}
                onChange={(e) => {
                  setWebhookSecretInput(e.target.value);
                  setWebhookSecretError(null);
                }}
              />
              {webhookSecretError ? (
                <p className="text-xs font-medium text-destructive">{webhookSecretError}</p>
              ) : null}
            </div>
            {webhookDialogEntity?.webhookUrl ? (
              <div className="space-y-1.5">
                <Label>Inbound Webhook URL</Label>
                <CopyableCodeCell value={webhookDialogEntity.webhookUrl} label="Webhook URL" />
              </div>
            ) : null}
          </div>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => setWebhookDialogEntity(null)}
            >
              Cancel
            </Button>
            <Button
              type="button"
              size="sm"
              disabled={saveEntitiesMutation.isPending}
              onClick={handleSaveWebhookDialog}
            >
              Save Webhook
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Custom Sync From Date Modal */}
      <Dialog
        open={customSyncFromEntity !== null}
        onOpenChange={(open) => {
          if (!open) {
            setCustomSyncFromEntity(null);
            setCustomSyncFromError(null);
          }
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>Custom Sync Start (UTC)</DialogTitle>
            <DialogDescription>
              Choose the UTC start timestamp for{' '}
              <span className="font-mono font-semibold text-foreground">
                {customSyncFromEntity?.sourceEntityName}
              </span>
              .
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-4 py-2">
            <ApiProblemBanner
              problem={
                saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
                  ? saveEntitiesMutation.data.error
                  : null
              }
            />
            <div className="space-y-1.5">
              <Label htmlFor="custom-sync-from-utc">Start Date &amp; Time (UTC)</Label>
              <Input
                id="custom-sync-from-utc"
                type="datetime-local"
                className="font-mono"
                value={customSyncFromInput}
                onChange={(e) => {
                  setCustomSyncFromInput(e.target.value);
                  setCustomSyncFromError(null);
                }}
              />
              {customSyncFromError ? (
                <p className="text-xs font-medium text-destructive">{customSyncFromError}</p>
              ) : null}
            </div>
          </div>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => setCustomSyncFromEntity(null)}
            >
              Cancel
            </Button>
            <Button
              type="button"
              size="sm"
              disabled={saveEntitiesMutation.isPending}
              onClick={handleSaveCustomSyncFromDialog}
            >
              Save Start Window
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <AuditedActionDialog
        open={resetTarget !== null}
        onOpenChange={(open) => {
          if (!open) setResetTarget(null);
        }}
        title="Reset Sync Checkpoint"
        description={
          resetTarget
            ? `Clearing the checkpoint for ${resetTarget.sourceEntityName} triggers a full resync on the next run.`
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
