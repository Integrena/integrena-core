import {
  Badge,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  Checkbox,
  CopyableCodeCell,
  DataTable,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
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
  Switch,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import {
  ArrowLeft,
  CheckCircle2,
  Play,
  RefreshCw,
  RotateCcw,
  Sparkles,
  Trash2,
} from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useConnectionDetail,
  useDeleteConnection,
  useDiscoverConnectionEntities,
  useOperatorSession,
  useResetEntityCheckpoint,
  useSaveConnectionEntities,
  useTestConnection,
  useTriggerEntitySync,
} from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  type ConnectionEntityConfig,
  ConnectionTestStatus,
  type DiscoveredEntity,
  type SaveConnectionEntityInput,
  SyncMode,
  type SyncModeValue,
  type SyncRun,
  SyncRunStatus,
} from '../../domain';
import { ApiProblemBanner, type CockpitNavigateFn } from '../shared';

export interface ConnectionDetailPageProps {
  readonly connectionId: string;
  readonly onNavigate: CockpitNavigateFn;
}

const SCHEDULE_PRESETS: readonly string[] = ['5m', '15m', '1h', '6h', '24h'];

function syncRunTone(status: SyncRun['status']) {
  switch (status) {
    case SyncRunStatus.COMPLETED:
      return StatusTone.HEALTHY;
    case SyncRunStatus.FAILED:
      return StatusTone.CRITICAL;
    case SyncRunStatus.RUNNING:
    case SyncRunStatus.QUEUED:
      return StatusTone.REPLAY;
  }
}

export function ConnectionDetailPage({
  connectionId,
  onNavigate,
}: ConnectionDetailPageProps): React.JSX.Element {
  const detailQuery = useConnectionDetail(connectionId);
  const testMutation = useTestConnection();
  const discoverMutation = useDiscoverConnectionEntities();
  const saveEntitiesMutation = useSaveConnectionEntities();
  const syncMutation = useTriggerEntitySync();
  const resetMutation = useResetEntityCheckpoint();
  const deleteMutation = useDeleteConnection();

  const session = useOperatorSession();
  const canOperate = canOperateCockpit(session.capabilities);
  const canAdmin = canExecuteReplay(session.capabilities);

  const [discoverOpen, setDiscoverOpen] = useState(false);
  const [discoveredItems, setDiscoveredItems] = useState<readonly DiscoveredEntity[]>([]);
  const [selectedNames, setSelectedNames] = useState<ReadonlySet<string>>(new Set());

  const [resetTarget, setResetTarget] = useState<ConnectionEntityConfig | null>(null);
  const [resetReason, setResetReason] = useState('Force full master-data resync');
  const [webhookModeDraftIds, setWebhookModeDraftIds] = useState<ReadonlySet<string>>(new Set());
  const [webhookSecretDrafts, setWebhookSecretDrafts] = useState<Readonly<Record<string, string>>>(
    {},
  );
  const [webhookDraftError, setWebhookDraftError] = useState<string | null>(null);

  const detail = detailQuery.data;

  const mutationProblem =
    (testMutation.data && !testMutation.data.ok ? testMutation.data.error : null) ??
    (discoverMutation.data && !discoverMutation.data.ok ? discoverMutation.data.error : null) ??
    (saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
      ? saveEntitiesMutation.data.error
      : null) ??
    (syncMutation.data && !syncMutation.data.ok ? syncMutation.data.error : null) ??
    (resetMutation.data && !resetMutation.data.ok ? resetMutation.data.error : null) ??
    (deleteMutation.data && !deleteMutation.data.ok ? deleteMutation.data.error : null);

  const clearMutationErrors = (): void => {
    testMutation.reset();
    discoverMutation.reset();
    saveEntitiesMutation.reset();
    syncMutation.reset();
    resetMutation.reset();
    deleteMutation.reset();
  };

  const handleDiscover = async (): Promise<void> => {
    clearMutationErrors();
    setDiscoverOpen(true);
    const res = await discoverMutation.mutateAsync(connectionId);
    if (res.ok) {
      setDiscoveredItems(res.value);
      setSelectedNames(
        new Set(res.value.filter((item) => !item.alreadySelected).map((item) => item.name)),
      );
    }
  };

  const handleToggleDiscovered = (entityName: string): void => {
    setSelectedNames((prev) => {
      const next = new Set(prev);
      if (next.has(entityName)) {
        next.delete(entityName);
      } else {
        next.add(entityName);
      }
      return next;
    });
  };

  const handleAddSelectedEntities = async (): Promise<void> => {
    const toSave: SaveConnectionEntityInput[] = discoveredItems
      .filter((item) => selectedNames.has(item.name))
      .map((item) => ({
        sourceEntityName: item.name,
        canonicalEntityType: item.canonicalEntityType,
        isEnabled: true,
        syncMode: SyncMode.MANUAL,
        scheduleInterval: null,
        webhookSecretRef: null,
        entitySchema: {
          primary_key: item.primaryKey,
          description: item.description,
        },
      }));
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

  const handleEntityPolicyChange = (
    entity: ConnectionEntityConfig,
    patch: {
      readonly isEnabled?: boolean;
      readonly syncMode?: SyncModeValue;
      readonly scheduleInterval?: string | null;
      readonly webhookSecretRef?: string | null;
    },
  ): void => {
    setWebhookDraftError(null);
    const nextMode = patch.syncMode ?? entity.syncMode;
    const nextWebhookSecret =
      patch.webhookSecretRef !== undefined ? patch.webhookSecretRef : entity.webhookSecretRef;

    if (nextMode === SyncMode.WEBHOOK && (!nextWebhookSecret || !nextWebhookSecret.trim())) {
      setWebhookModeDraftIds((prev) => new Set(prev).add(entity.id));
      setWebhookSecretDrafts((prev) => ({
        ...prev,
        [entity.id]: prev[entity.id] ?? entity.webhookSecretRef ?? '',
      }));
      setWebhookDraftError(
        'Enter a secret_store key for HMAC-SHA256 verification and click Save Webhook Secret.',
      );
      return;
    }

    if (nextMode !== SyncMode.WEBHOOK) {
      setWebhookModeDraftIds((prev) => {
        if (!prev.has(entity.id)) {
          return prev;
        }
        const next = new Set(prev);
        next.delete(entity.id);
        return next;
      });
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
            setWebhookModeDraftIds((prev) => {
              if (!prev.has(entity.id)) {
                return prev;
              }
              const next = new Set(prev);
              next.delete(entity.id);
              return next;
            });
          }
        },
      },
    );
  };

  const handleConfirmReset = async (): Promise<void> => {
    if (!resetTarget || !resetReason.trim()) {
      return;
    }
    clearMutationErrors();
    const res = await resetMutation.mutateAsync({
      connectionId,
      entityId: resetTarget.id,
      reason: resetReason.trim(),
    });
    if (res.ok) {
      setResetTarget(null);
    }
  };

  const handleDelete = async (): Promise<void> => {
    clearMutationErrors();
    const res = await deleteMutation.mutateAsync(connectionId);
    if (res.ok) {
      onNavigate({ to: '/connections' });
    }
  };

  const runColumns = useMemo<ColumnDef<SyncRun>[]>(
    () => [
      {
        accessorKey: 'id',
        header: 'Run ID',
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.id}</span>,
      },
      {
        accessorKey: 'triggerType',
        header: 'Trigger',
        cell: ({ row }) => <Badge variant="outline">{row.original.triggerType}</Badge>,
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
        cell: ({ row }) => (
          <span className="font-mono text-xs">
            {row.original.recordsFetched} / {row.original.recordsSynced} /{' '}
            {row.original.recordsFailed}
          </span>
        ),
      },
      {
        accessorKey: 'correlationId',
        header: 'Correlation ID',
        cell: ({ row }) => (
          <button
            type="button"
            className="font-mono text-xs text-primary underline-offset-2 hover:underline"
            onClick={() => onNavigate({ to: '/lineage', q: row.original.correlationId })}
          >
            {row.original.correlationId}
          </button>
        ),
      },
      {
        accessorKey: 'startedAtUtc',
        header: 'Started (UTC)',
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground">
            {formatUtcTimestamp(row.original.startedAtUtc)}
          </span>
        ),
      },
    ],
    [onNavigate],
  );

  if (detailQuery.isLoading) {
    return (
      <div className="space-y-4">
        <Skeleton className="h-14 rounded-xl" />
        <Skeleton className="h-64 rounded-xl" />
      </div>
    );
  }

  const conn = detail?.connection;

  return (
    <div className="space-y-6">
      <PageHeader
        title={conn ? conn.name : 'Connection Detail'}
        description={
          conn
            ? `${conn.category} · ${conn.vendor} · ${conn.protocol} · ${conn.endpointUrl}`
            : 'Inspect connection health, discover entities, and manage Temporal sync schedules.'
        }
        actions={
          <div className="flex flex-wrap items-center gap-2">
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => onNavigate({ to: '/connections' })}
              className="gap-1.5"
            >
              <ArrowLeft aria-hidden="true" className="h-3.5 w-3.5" />
              <span>All Connections</span>
            </Button>
            {canOperate && conn ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={testMutation.isPending}
                onClick={() => {
                  clearMutationErrors();
                  testMutation.mutate(conn.id);
                }}
                className="gap-1.5"
              >
                <CheckCircle2 aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Test Connection</span>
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
          </div>
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem ?? mutationProblem}
        onRetry={() => void detailQuery.refetch()}
        titlePrefix={detailQuery.problem ? 'Unable to Load Connection' : 'Connection Action Failed'}
      />

      {webhookDraftError ? (
        <p role="alert" className="text-xs font-medium text-destructive">
          {webhookDraftError}
        </p>
      ) : null}

      {detail && conn ? (
        <Tabs defaultValue="entities">
          <TabsList>
            <TabsTrigger value="entities">
              Entities & Sync ({detail.entities.length})
            </TabsTrigger>
            <TabsTrigger value="runs">Sync Runs ({detail.recentRuns.length})</TabsTrigger>
            <TabsTrigger value="overview">Overview & Health</TabsTrigger>
          </TabsList>

          <TabsContent value="entities" className="mt-4 space-y-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <p className="text-xs text-muted-foreground">
                Select entities from the remote endpoint and choose Manual, Scheduled (Temporal
                Schedule), or HMAC-signed Webhook sync.
              </p>
              {canOperate ? (
                <Button
                  type="button"
                  size="sm"
                  disabled={discoverMutation.isPending}
                  onClick={() => void handleDiscover()}
                  className="gap-1.5"
                >
                  <Sparkles aria-hidden="true" className="h-3.5 w-3.5" />
                  <span>Discover Entities</span>
                </Button>
              ) : null}
            </div>

            {detail.entities.length === 0 ? (
              <Card>
                <CardContent className="flex flex-col items-center gap-3 py-12 text-center">
                  <Sparkles aria-hidden="true" className="h-6 w-6 text-muted-foreground" />
                  <p className="text-sm font-medium text-foreground">No entities selected yet</p>
                  <p className="text-xs text-muted-foreground">
                    Click Discover Entities to inspect available master data tables on this
                    endpoint.
                  </p>
                </CardContent>
              </Card>
            ) : (
              <div className="space-y-3">
                {detail.entities.map((entity) => (
                  <Card key={entity.id}>
                    <CardContent className="flex flex-col gap-4 pt-5">
                      <div className="flex flex-wrap items-start justify-between gap-3">
                        <div className="space-y-1">
                          <div className="flex items-center gap-2">
                            <span className="font-semibold text-sm text-foreground">
                              {entity.sourceEntityName}
                            </span>
                            <Badge variant="secondary">{entity.canonicalEntityType}</Badge>
                            {entity.temporalScheduleId ? (
                              <Badge variant="outline" className="font-mono text-[10px]">
                                Temporal Schedule Active
                              </Badge>
                            ) : null}
                          </div>
                          <div className="flex flex-wrap items-center gap-3 font-mono text-[11px] text-muted-foreground">
                            <span>Synced: {entity.totalRecordsSynced.toLocaleString()}</span>
                            <span>
                              Cursor: {entity.checkpointCursor ?? 'Full pull (no cursor)'}
                            </span>
                            <span>
                              Last sync:{' '}
                              {entity.lastSyncedAtUtc
                                ? formatUtcTimestamp(entity.lastSyncedAtUtc)
                                : 'Never'}
                            </span>
                          </div>
                        </div>

                        <div className="flex flex-wrap items-center gap-2">
                          <div className="flex items-center gap-2 pr-2">
                            <Switch
                              checked={entity.isEnabled}
                              disabled={!canOperate || saveEntitiesMutation.isPending}
                              onCheckedChange={(checked) =>
                                handleEntityPolicyChange(entity, { isEnabled: checked })
                              }
                              aria-label={`Enable ${entity.sourceEntityName}`}
                            />
                            <span className="text-xs text-muted-foreground">
                              {entity.isEnabled ? 'Enabled' : 'Paused'}
                            </span>
                          </div>

                          {canOperate ? (
                            <Button
                              type="button"
                              size="sm"
                              disabled={syncMutation.isPending}
                              onClick={() => {
                                clearMutationErrors();
                                syncMutation.mutate({
                                  connectionId: conn.id,
                                  entityId: entity.id,
                                });
                              }}
                              className="gap-1.5"
                            >
                              <Play aria-hidden="true" className="h-3.5 w-3.5" />
                              <span>Sync Now</span>
                            </Button>
                          ) : null}

                          {canAdmin ? (
                            <Button
                              type="button"
                              size="sm"
                              variant="outline"
                              onClick={() => setResetTarget(entity)}
                              className="gap-1.5"
                            >
                              <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                              <span>Reset Checkpoint</span>
                            </Button>
                          ) : null}
                        </div>
                      </div>

                      <div className="grid grid-cols-1 gap-3 border-t border-border pt-3 md:grid-cols-3">
                        <div className="space-y-1">
                          <Label className="text-xs">Sync Mode</Label>
                          <Select
                            value={
                              webhookModeDraftIds.has(entity.id)
                                ? SyncMode.WEBHOOK
                                : entity.syncMode
                            }
                            disabled={!canOperate || saveEntitiesMutation.isPending}
                            onValueChange={(value) =>
                              handleEntityPolicyChange(entity, {
                                syncMode: value as SyncModeValue,
                              })
                            }
                          >
                            <SelectTrigger className="h-8 text-xs">
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                              <SelectItem value={SyncMode.MANUAL}>MANUAL (On-Demand)</SelectItem>
                              <SelectItem value={SyncMode.SCHEDULED}>
                                SCHEDULED (Temporal Schedule)
                              </SelectItem>
                              <SelectItem value={SyncMode.WEBHOOK}>
                                WEBHOOK (HMAC Inbound Push)
                              </SelectItem>
                            </SelectContent>
                          </Select>
                        </div>

                        {!webhookModeDraftIds.has(entity.id) &&
                        entity.syncMode === SyncMode.SCHEDULED ? (
                          <div className="space-y-1">
                            <Label className="text-xs">Schedule Cadence</Label>
                            <Select
                              value={entity.scheduleInterval ?? '15m'}
                              disabled={!canOperate || saveEntitiesMutation.isPending}
                              onValueChange={(value) =>
                                handleEntityPolicyChange(entity, {
                                  syncMode: SyncMode.SCHEDULED,
                                  scheduleInterval: value,
                                })
                              }
                            >
                              <SelectTrigger className="h-8 text-xs font-mono">
                                <SelectValue />
                              </SelectTrigger>
                              <SelectContent>
                                {SCHEDULE_PRESETS.map((cadence) => (
                                  <SelectItem key={cadence} value={cadence}>
                                    Every {cadence}
                                  </SelectItem>
                                ))}
                              </SelectContent>
                            </Select>
                          </div>
                        ) : null}

                        {webhookModeDraftIds.has(entity.id) ||
                        entity.syncMode === SyncMode.WEBHOOK ? (
                          <div className="space-y-2 md:col-span-2">
                            <div className="space-y-1">
                              <Label htmlFor={`wh-secret-${entity.id}`} className="text-xs">
                                Webhook HMAC Secret Ref <span className="text-destructive">*</span>
                              </Label>
                              <div className="flex items-center gap-2">
                                <Input
                                  id={`wh-secret-${entity.id}`}
                                  className="h-8 font-mono text-xs"
                                  placeholder="e.g. sap_isu_webhook_hmac"
                                  disabled={!canOperate || saveEntitiesMutation.isPending}
                                  value={
                                    webhookSecretDrafts[entity.id] ??
                                    entity.webhookSecretRef ??
                                    ''
                                  }
                                  onChange={(e) =>
                                    setWebhookSecretDrafts((prev) => ({
                                      ...prev,
                                      [entity.id]: e.target.value,
                                    }))
                                  }
                                />
                                {canOperate ? (
                                  <Button
                                    type="button"
                                    size="sm"
                                    variant="secondary"
                                    disabled={saveEntitiesMutation.isPending}
                                    onClick={() =>
                                      handleEntityPolicyChange(entity, {
                                        syncMode: SyncMode.WEBHOOK,
                                        webhookSecretRef:
                                          webhookSecretDrafts[entity.id] ??
                                          entity.webhookSecretRef ??
                                          '',
                                      })
                                    }
                                    className="h-8 shrink-0 text-xs"
                                  >
                                    Save Webhook Secret
                                  </Button>
                                ) : null}
                              </div>
                            </div>
                            {entity.syncMode === SyncMode.WEBHOOK ? (
                              <div className="space-y-1">
                                <Label className="text-xs">Inbound Webhook Endpoint</Label>
                                <CopyableCodeCell
                                  value={entity.webhookUrl}
                                  label="Inbound webhook URL"
                                />
                              </div>
                            ) : null}
                          </div>
                        ) : null}
                      </div>
                    </CardContent>
                  </Card>
                ))}
              </div>
            )}
          </TabsContent>

          <TabsContent value="runs" className="mt-4">
            <DataTable
              columns={runColumns}
              data={detail.recentRuns}
              getRowId={(r) => r.id}
              ariaLabel="Connection sync run history"
              emptyTitle="No sync runs yet"
              emptyDescription="Trigger Sync Now, enable a Temporal Schedule, or push a signed webhook to see execution runs here."
            />
          </TabsContent>

          <TabsContent value="overview" className="mt-4 space-y-4">
            <Card>
              <CardHeader>
                <CardTitle className="text-base">Connection Configuration</CardTitle>
              </CardHeader>
              <CardContent className="grid grid-cols-1 gap-4 text-xs md:grid-cols-2">
                <div>
                  <div className="text-muted-foreground">Slug</div>
                  <div className="font-mono font-medium text-foreground">{conn.slug}</div>
                </div>
                <div>
                  <div className="text-muted-foreground">Last Health Test</div>
                  <div className="flex items-center gap-2 pt-0.5">
                    <StatusBadge
                      label={conn.lastTestStatus ?? 'UNTESTED'}
                      tone={
                        conn.lastTestStatus === ConnectionTestStatus.HEALTHY
                          ? StatusTone.HEALTHY
                          : conn.lastTestStatus
                            ? StatusTone.CRITICAL
                            : StatusTone.NEUTRAL
                      }
                    />
                    {conn.lastTestedAtUtc ? (
                      <span className="font-mono text-[11px] text-muted-foreground">
                        {formatUtcTimestamp(conn.lastTestedAtUtc)}
                      </span>
                    ) : null}
                  </div>
                </div>
                <div>
                  <div className="text-muted-foreground">Authentication</div>
                  <div className="font-mono text-foreground">
                    {conn.authType}
                    {conn.secretRef ? ` (secret_ref: ${conn.secretRef})` : ''}
                  </div>
                </div>
                <div>
                  <div className="text-muted-foreground">mTLS Certificate Path</div>
                  <div className="font-mono text-foreground">
                    {conn.mtlsCertPath ?? 'Not configured'}
                  </div>
                </div>
              </CardContent>
            </Card>

            {canAdmin ? (
              <Card className="border-destructive/40">
                <CardHeader>
                  <CardTitle className="text-sm text-destructive">Danger Zone</CardTitle>
                </CardHeader>
                <CardContent className="flex flex-wrap items-center justify-between gap-3 text-xs">
                  <p className="text-muted-foreground">
                    Deleting this connection tears down all bound Temporal Schedules and removes its
                    entity sync policies.
                  </p>
                  <Button
                    type="button"
                    variant="destructive"
                    size="sm"
                    disabled={deleteMutation.isPending}
                    onClick={() => void handleDelete()}
                    className="gap-1.5"
                  >
                    <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
                    <span>Delete Connection</span>
                  </Button>
                </CardContent>
              </Card>
            ) : null}
          </TabsContent>
        </Tabs>
      ) : null}

      <Dialog open={discoverOpen} onOpenChange={setDiscoverOpen}>
        <DialogContent className="max-w-xl">
          <DialogHeader>
            <DialogTitle>Discover Entities</DialogTitle>
            <DialogDescription>
              Select master-data entities discovered from this utility endpoint to enable syncing.
            </DialogDescription>
          </DialogHeader>

          {discoverMutation.isPending ? (
            <div className="space-y-2 py-4">
              <Skeleton className="h-12 rounded-lg" />
              <Skeleton className="h-12 rounded-lg" />
            </div>
          ) : discoveredItems.length === 0 ? (
            <p className="py-4 text-xs text-muted-foreground">
              No entities were returned by this endpoint.
            </p>
          ) : (
            <div className="max-h-72 space-y-2 overflow-y-auto py-2">
              {discoveredItems.map((item) => (
                <label
                  key={item.name}
                  className="flex cursor-pointer items-start gap-3 rounded-lg border border-border p-3 hover:bg-muted/40"
                >
                  <Checkbox
                    checked={selectedNames.has(item.name)}
                    onCheckedChange={() => handleToggleDiscovered(item.name)}
                  />
                  <div className="space-y-1 text-xs">
                    <div className="flex items-center gap-2">
                      <span className="font-semibold text-foreground">{item.name}</span>
                      <Badge variant="secondary">{item.canonicalEntityType}</Badge>
                      {item.alreadySelected ? (
                        <Badge variant="outline">Already Configured</Badge>
                      ) : null}
                    </div>
                    <p className="text-muted-foreground">{item.description}</p>
                    <div className="font-mono text-[11px] text-muted-foreground">
                      PK: {item.primaryKey} · {item.fields.length} fields
                    </div>
                  </div>
                </label>
              ))}
            </div>
          )}

          <DialogFooter>
            <Button type="button" variant="outline" onClick={() => setDiscoverOpen(false)}>
              Cancel
            </Button>
            <Button
              type="button"
              disabled={selectedNames.size === 0 || saveEntitiesMutation.isPending}
              onClick={() => void handleAddSelectedEntities()}
            >
              Add Selected ({selectedNames.size})
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={resetTarget !== null} onOpenChange={(open) => !open && setResetTarget(null)}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Reset Sync Checkpoint</DialogTitle>
            <DialogDescription>
              Clearing the checkpoint for {resetTarget?.sourceEntityName} causes the next sync run
              to perform a full resync. This action is logged to the NERC CIP audit log.
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-2 py-2">
            <Label htmlFor="reset-reason">Audit Reason</Label>
            <Input
              id="reset-reason"
              value={resetReason}
              onChange={(e) => setResetReason(e.target.value)}
            />
          </div>
          <DialogFooter>
            <Button type="button" variant="outline" onClick={() => setResetTarget(null)}>
              Cancel
            </Button>
            <Button
              type="button"
              disabled={!resetReason.trim() || resetMutation.isPending}
              onClick={() => void handleConfirmReset()}
            >
              Confirm Reset
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
