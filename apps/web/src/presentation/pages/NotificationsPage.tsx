import {
  type ApiProblem,
  Badge,
  Button,
  ConfirmActionDialog,
  DataTable,
  DataTableColumnHeader,
  FormSection,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  StatusBadge,
  StatusSwitchCell,
  Switch,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import {
  Bell,
  ChevronLeft,
  ChevronRight,
  Pencil,
  Plus,
  RefreshCw,
  RotateCcw,
  Send,
  ShieldAlert,
  Sliders,
  Trash2,
} from 'lucide-react';
import React, { useCallback, useMemo, useState } from 'react';
import {
  useAcknowledgeNotification,
  useDebouncedValue,
  useDeleteNotificationRoute,
  useMarkAllNotificationsRead,
  useMarkNotificationRead,
  useNotificationDeliveries,
  useNotificationInbox,
  useNotificationPreferences,
  useNotificationRoutes,
  useOperatorSession,
  useRetryNotificationDelivery,
  useUpdateNotificationPreference,
  useUpsertNotificationRoute,
} from '../../application';
import {
  AlertCategory,
  type AlertCategoryValue,
  canExecuteReplay,
  canOperateCockpit,
  NotificationChannel,
  type NotificationChannelValue,
  type NotificationDeliveryItem,
  NotificationDeliveryStatus,
  type NotificationDeliveryStatusValue,
  type NotificationRouteItem,
  NotificationSeverity,
  type NotificationSeverityValue,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  mapOpsStatusTone,
} from '../shared';
import { AlertRuleSheet } from './notifications/AlertRuleSheet';
import { NotificationInboxTab } from './notifications/NotificationInboxTab';
import { SendTestAlertDialog } from './notifications/SendTestAlertDialog';

export interface NotificationsPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

const ALL_VALUE = '__ALL__';
const PAGE_SIZE = 25;

const PREFERENCE_CHANNELS: readonly NotificationChannelValue[] = [
  NotificationChannel.IN_APP,
  NotificationChannel.EMAIL,
];

const DEFAULT_EVENT_TYPES: readonly string[] = [
  'energy.outage.escalated',
  'energy.quarantine.threshold_breached',
  'energy.sync.failed',
  'energy.replay.completed',
];

const SEVERITY_VALUES: readonly NotificationSeverityValue[] = [
  NotificationSeverity.INFO,
  NotificationSeverity.WARNING,
  NotificationSeverity.HIGH,
  NotificationSeverity.CRITICAL,
];

const CATEGORY_VALUES: readonly AlertCategoryValue[] = [
  AlertCategory.OUTAGE,
  AlertCategory.DATA_QUALITY,
  AlertCategory.SYNC,
  AlertCategory.REPLAY,
  AlertCategory.SECURITY,
  AlertCategory.SYSTEM,
];

const DELIVERY_STATUS_VALUES: readonly NotificationDeliveryStatusValue[] = [
  NotificationDeliveryStatus.PENDING,
  NotificationDeliveryStatus.DELIVERED,
  NotificationDeliveryStatus.FAILED,
];

const CHANNEL_VALUES: readonly NotificationChannelValue[] = [
  NotificationChannel.IN_APP,
  NotificationChannel.LOCAL_SINK,
  NotificationChannel.EMAIL,
  NotificationChannel.WEBHOOK,
  NotificationChannel.SLACK,
  NotificationChannel.TEAMS,
  NotificationChannel.PAGERDUTY,
];

interface PreferenceRow {
  readonly eventType: string;
}

export function NotificationsPage({ onNavigate }: NotificationsPageProps): React.JSX.Element {
  const { capabilities, orgUnitId, subject } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);

  // Inbox filters & scope-keyed pagination
  const [severityFilter, setSeverityFilter] = useState<string>(ALL_VALUE);
  const [categoryFilter, setCategoryFilter] = useState<string>(ALL_VALUE);
  const [unreadOnly, setUnreadOnly] = useState<boolean>(false);
  const [inboxSearch, setInboxSearch] = useState<string>('');
  const debouncedInboxSearch = useDebouncedValue(inboxSearch.trim(), 300);

  const inboxScopeKey = `${orgUnitId}::${subject}::${severityFilter}::${categoryFilter}::${String(unreadOnly)}::${debouncedInboxSearch}`;
  const [inboxPagination, setInboxPagination] = useState<{
    readonly scopeKey: string;
    readonly offset: number;
  }>({ scopeKey: inboxScopeKey, offset: 0 });
  const inboxOffset = inboxPagination.scopeKey === inboxScopeKey ? inboxPagination.offset : 0;

  // Delivery Log filters & scope-keyed pagination
  const [deliveryStatusFilter, setDeliveryStatusFilter] = useState<string>(ALL_VALUE);
  const [deliveryChannelFilter, setDeliveryChannelFilter] = useState<string>(ALL_VALUE);
  const deliveryScopeKey = `${orgUnitId}::${subject}::${deliveryStatusFilter}::${deliveryChannelFilter}`;
  const [deliveryPagination, setDeliveryPagination] = useState<{
    readonly scopeKey: string;
    readonly offset: number;
  }>({ scopeKey: deliveryScopeKey, offset: 0 });
  const deliveryOffset =
    deliveryPagination.scopeKey === deliveryScopeKey ? deliveryPagination.offset : 0;

  // Modals & sheets
  const [retryTarget, setRetryTarget] = useState<NotificationDeliveryItem | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<NotificationRouteItem | null>(null);
  const [deleteProblem, setDeleteProblem] = useState<ApiProblem | null>(null);
  const [testModalOpen, setTestModalOpen] = useState<boolean>(false);
  const [ruleSheetOpen, setRuleSheetOpen] = useState<boolean>(false);
  const [editingRoute, setEditingRoute] = useState<NotificationRouteItem | null>(null);

  const inboxQuery = useNotificationInbox({
    severity:
      severityFilter === ALL_VALUE
        ? undefined
        : SEVERITY_VALUES.find((v) => v === severityFilter),
    category:
      categoryFilter === ALL_VALUE
        ? undefined
        : CATEGORY_VALUES.find((v) => v === categoryFilter),
    unreadOnly,
    search: debouncedInboxSearch || undefined,
    limit: PAGE_SIZE,
    offset: inboxOffset,
  });
  const deliveriesQuery = useNotificationDeliveries({
    status:
      deliveryStatusFilter === ALL_VALUE
        ? undefined
        : DELIVERY_STATUS_VALUES.find((v) => v === deliveryStatusFilter),
    channel:
      deliveryChannelFilter === ALL_VALUE
        ? undefined
        : CHANNEL_VALUES.find((v) => v === deliveryChannelFilter),
    limit: PAGE_SIZE,
    offset: deliveryOffset,
  });
  const routesQuery = useNotificationRoutes();
  const prefsQuery = useNotificationPreferences();

  const markRead = useMarkNotificationRead();
  const markAllRead = useMarkAllNotificationsRead();
  const acknowledge = useAcknowledgeNotification();
  const retryDelivery = useRetryNotificationDelivery();
  const upsertRoute = useUpsertNotificationRoute();
  const deleteRoute = useDeleteNotificationRoute();
  const updatePref = useUpdateNotificationPreference();

  const inboxItems = inboxQuery.data?.items ?? [];
  const inboxTotal = inboxQuery.data?.total ?? 0;
  const unreadCount = inboxQuery.data?.unreadCount ?? 0;
  const deliveries = deliveriesQuery.data?.items ?? [];
  const deliveriesTotal = deliveriesQuery.data?.total ?? 0;
  const routes = routesQuery.data ?? [];
  const prefs = prefsQuery.data ?? [];

  const knownEventRows = useMemo<PreferenceRow[]>(
    () =>
      Array.from(
        new Set([
          ...DEFAULT_EVENT_TYPES,
          ...routes.map((r) => r.eventType),
          ...prefs.map((p) => p.eventType),
        ]),
      )
        .sort()
        .map((eventType) => ({ eventType })),
    [prefs, routes],
  );

  const prefMap = useMemo(() => {
    const m = new Map<string, boolean>();
    for (const p of prefs) {
      m.set(`${p.eventType}::${p.channel}`, p.enabled);
    }
    return m;
  }, [prefs]);

  const handleToggleRouteEnabled = useCallback(
    (route: NotificationRouteItem, nextEnabled: boolean) => {
      upsertRoute.mutate({
        routeId: route.id,
        name: route.name,
        eventType: route.eventType,
        channel: route.channel,
        minSeverity: route.minSeverity,
        targetAudiences: route.targetAudiences,
        endpointUrl: route.endpointUrl,
        secretRef: route.secretRef,
        channelConfig: route.channelConfig,
        cooldownSeconds: route.cooldownSeconds,
        nonSuppressible: route.nonSuppressible,
        enabled: nextEnabled,
      });
    },
    [upsertRoute],
  );

  const handleConfirmDeleteRoute = async () => {
    if (!deleteTarget) return;
    setDeleteProblem(null);
    try {
      const res = await deleteRoute.mutateAsync(deleteTarget.id);
      if (res.ok) {
        setDeleteTarget(null);
      } else {
        setDeleteProblem(res.error);
      }
    } catch (error) {
      setDeleteProblem({
        code: 'NETWORK_FAILURE',
        status: 0,
        message: error instanceof Error ? error.message : 'Unable to delete alert rule.',
      });
    }
  };

  const handleConfirmRetry = async ({ reason }: { readonly reason: string }): Promise<boolean> => {
    if (!retryTarget) return false;
    try {
      const res = await retryDelivery.mutateAsync({ deliveryId: retryTarget.id, reason });
      return res.ok;
    } catch {
      return false;
    }
  };

  const deliveryColumns = useMemo<ColumnDef<NotificationDeliveryItem>[]>(
    () => [
      {
        accessorKey: 'routeName',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Route" />,
        cell: ({ row }) => (
          <span className="text-xs font-semibold text-foreground">{row.original.routeName}</span>
        ),
      },
      {
        accessorKey: 'channel',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Channel" />,
        cell: ({ row }) => (
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.channel}
          </Badge>
        ),
      },
      {
        accessorKey: 'status',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        accessorKey: 'httpStatus',
        header: ({ column }) => (
          <DataTableColumnHeader column={column} title="HTTP" align="right" />
        ),
        meta: { cellClassName: 'text-right font-mono text-xs tabular-nums' },
        cell: ({ row }) => row.original.httpStatus ?? '—',
      },
      {
        accessorKey: 'attemptCount',
        header: ({ column }) => (
          <DataTableColumnHeader column={column} title="Attempts" align="right" />
        ),
        meta: { cellClassName: 'text-right font-mono text-xs tabular-nums' },
        cell: ({ row }) => row.original.attemptCount,
      },
      {
        id: 'error',
        header: 'Error / Detail',
        cell: ({ row }) => (
          <span
            title={row.original.errorMessage ?? row.original.errorCode ?? undefined}
            className="block max-w-[280px] truncate text-xs text-muted-foreground"
          >
            {row.original.errorMessage ?? row.original.errorCode ?? '—'}
          </span>
        ),
      },
      {
        id: 'action',
        header: () => <span className="sr-only">Action</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => {
          const d = row.original;
          if (
            d.status !== NotificationDeliveryStatus.FAILED ||
            d.channel === NotificationChannel.IN_APP
          ) {
            return null;
          }
          return (
            <Button
              type="button"
              variant="outline"
              size="xs"
              className="gap-1"
              disabled={!canOperate}
              onClick={() => {
                retryDelivery.reset();
                setRetryTarget(d);
              }}
            >
              <RotateCcw aria-hidden="true" className="h-3 w-3" />
              Retry
            </Button>
          );
        },
      },
    ],
    [canOperate, retryDelivery],
  );

  const ruleColumns = useMemo<ColumnDef<NotificationRouteItem>[]>(
    () => [
      {
        accessorKey: 'name',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Rule Name" />,
        cell: ({ row }) => (
          <span className="text-xs font-semibold text-foreground">{row.original.name}</span>
        ),
      },
      {
        accessorKey: 'eventType',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Event Type" />,
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.eventType}</span>,
      },
      {
        accessorKey: 'channel',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Channel" />,
        cell: ({ row }) => (
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.channel}
          </Badge>
        ),
      },
      {
        accessorKey: 'minSeverity',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Min Severity" />,
        cell: ({ row }) => (
          <StatusBadge
            label={row.original.minSeverity}
            tone={mapOpsStatusTone(row.original.minSeverity)}
          />
        ),
      },
      {
        accessorKey: 'cooldownSeconds',
        header: ({ column }) => (
          <DataTableColumnHeader column={column} title="Cooldown" align="right" />
        ),
        meta: { cellClassName: 'text-right font-mono text-xs tabular-nums' },
        cell: ({ row }) => `${row.original.cooldownSeconds}s`,
      },
      {
        accessorKey: 'enabled',
        header: 'Enabled',
        meta: { stopRowClick: true },
        cell: ({ row }) => (
          <StatusSwitchCell
            checked={row.original.enabled}
            disabled={!canAdmin || upsertRoute.isPending}
            label={`Toggle rule ${row.original.name}`}
            activeLabel="On"
            inactiveLabel="Off"
            onToggle={(checked) => handleToggleRouteEnabled(row.original, checked)}
          />
        ),
      },
      {
        accessorKey: 'nonSuppressible',
        header: 'Policy',
        cell: ({ row }) =>
          row.original.nonSuppressible ? (
            <Badge variant="destructive" className="text-xs">
              Non-Suppressible
            </Badge>
          ) : (
            <Badge variant="secondary" className="text-xs">
              Standard
            </Badge>
          ),
      },
      ...(canAdmin
        ? [
            {
              id: 'actions',
              header: () => <span className="sr-only">Actions</span>,
              meta: { stopRowClick: true, cellClassName: 'text-right' },
              cell: ({ row }: { readonly row: { readonly original: NotificationRouteItem } }) => {
                const r = row.original;
                return (
                  <div className="inline-flex items-center justify-end gap-1">
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-xs"
                      aria-label={`Edit rule ${r.name}`}
                      onClick={() => {
                        setEditingRoute(r);
                        setRuleSheetOpen(true);
                      }}
                    >
                      <Pencil aria-hidden="true" className="h-3.5 w-3.5" />
                    </Button>
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-xs"
                      className="text-destructive hover:bg-destructive/10 hover:text-destructive"
                      aria-label={`Delete rule ${r.name}`}
                      onClick={() => {
                        setDeleteProblem(null);
                        setDeleteTarget(r);
                      }}
                    >
                      <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
                    </Button>
                  </div>
                );
              },
            } satisfies ColumnDef<NotificationRouteItem>,
          ]
        : []),
    ],
    [canAdmin, handleToggleRouteEnabled, upsertRoute.isPending],
  );

  const preferenceColumns = useMemo<ColumnDef<PreferenceRow>[]>(
    () => [
      {
        accessorKey: 'eventType',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Event Type" />,
        cell: ({ row }) => (
          <span className="font-mono text-xs font-medium text-foreground">
            {row.original.eventType}
          </span>
        ),
      },
      ...PREFERENCE_CHANNELS.map(
        (channel): ColumnDef<PreferenceRow> => ({
          id: channel,
          header: () => <span className="block text-center">{channel}</span>,
          meta: { cellClassName: 'text-center', stopRowClick: true },
          cell: ({ row }) => {
            const eventType = row.original.eventType;
            const isMandatory = routes.some(
              (r) =>
                r.enabled &&
                r.eventType === eventType &&
                r.channel === channel &&
                r.nonSuppressible,
            );
            const isEnabled = isMandatory || (prefMap.get(`${eventType}::${channel}`) ?? true);
            return (
              <div className="inline-flex items-center justify-center gap-2">
                <Switch
                  aria-label={`Toggle ${eventType} on ${channel}`}
                  checked={isEnabled}
                  disabled={isMandatory || updatePref.isPending}
                  onCheckedChange={(checked) =>
                    updatePref.mutate({
                      eventType,
                      channel,
                      enabled: checked,
                    })
                  }
                />
                {isMandatory ? (
                  <Badge
                    variant="outline"
                    className="text-xs"
                    title="Locked by non-suppressible safety policy"
                  >
                    Mandatory
                  </Badge>
                ) : null}
              </div>
            );
          },
        }),
      ),
    ],
    [prefMap, routes, updatePref],
  );

  const retryProblem =
    retryDelivery.data && !retryDelivery.data.ok ? retryDelivery.data.error : null;
  const isFetchingAny =
    inboxQuery.isFetching ||
    deliveriesQuery.isFetching ||
    routesQuery.isFetching ||
    prefsQuery.isFetching;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Notifications"
        actions={
          <>
            {canAdmin ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="gap-1.5"
                onClick={() => setTestModalOpen(true)}
              >
                <Send aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Send Test Alert</span>
              </Button>
            ) : null}
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isFetchingAny}
              className="gap-1.5"
              onClick={() => {
                void inboxQuery.refetch();
                void deliveriesQuery.refetch();
                void routesQuery.refetch();
                void prefsQuery.refetch();
              }}
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${isFetchingAny ? 'animate-spin' : ''}`}
              />
              <span>Refresh</span>
            </Button>
          </>
        }
      />

      <Tabs defaultValue="inbox" className="space-y-4">
        <TabsList variant="underline">
          <TabsTrigger value="inbox" variant="underline" className="gap-1.5">
            <Bell aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Inbox {unreadCount > 0 ? `(${unreadCount})` : ''}</span>
          </TabsTrigger>
          <TabsTrigger value="deliveries" variant="underline" className="gap-1.5">
            <Send aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Delivery Log ({deliveriesTotal})</span>
          </TabsTrigger>
          <TabsTrigger value="rules" variant="underline" className="gap-1.5">
            <ShieldAlert aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Alert Rules ({routes.length})</span>
          </TabsTrigger>
          <TabsTrigger value="preferences" variant="underline" className="gap-1.5">
            <Sliders aria-hidden="true" className="h-3.5 w-3.5" />
            <span>My Preferences</span>
          </TabsTrigger>
        </TabsList>

        <TabsContent value="inbox" className="mt-4">
          <NotificationInboxTab
            items={inboxItems}
            total={inboxTotal}
            unreadCount={unreadCount}
            pageSize={PAGE_SIZE}
            offset={inboxOffset}
            isLoading={inboxQuery.isLoading}
            isFetching={inboxQuery.isFetching}
            problem={inboxQuery.problem}
            severityFilter={severityFilter}
            categoryFilter={categoryFilter}
            unreadOnly={unreadOnly}
            search={inboxSearch}
            onSeverityChange={setSeverityFilter}
            onCategoryChange={setCategoryFilter}
            onUnreadOnlyChange={setUnreadOnly}
            onSearchChange={setInboxSearch}
            onOffsetChange={(offset) =>
              setInboxPagination({ scopeKey: inboxScopeKey, offset })
            }
            onRetry={() => void inboxQuery.refetch()}
            onMarkRead={(id) => markRead.mutate(id)}
            onMarkAllRead={() => markAllRead.mutate()}
            onAcknowledge={(id) => acknowledge.mutate(id)}
            markingId={markRead.isPending ? markRead.variables : undefined}
            acknowledgingId={acknowledge.isPending ? acknowledge.variables : undefined}
            isMarkingAllRead={markAllRead.isPending}
            onNavigate={onNavigate}
          />
        </TabsContent>

        <TabsContent value="deliveries" className="mt-4 space-y-4">
          <ApiProblemBanner
            problem={deliveriesQuery.problem}
            titlePrefix="Unable to Load Delivery Log"
            onRetry={() => void deliveriesQuery.refetch()}
          />

          <DataTable
            variant="grid"
            columns={deliveryColumns}
            data={deliveries}
            getRowId={(d) => d.id}
            isLoading={deliveriesQuery.isLoading}
            ariaLabel="Notification channel delivery log"
            hasActiveFilters={
              deliveryStatusFilter !== ALL_VALUE || deliveryChannelFilter !== ALL_VALUE
            }
            onClearFilters={() => {
              setDeliveryStatusFilter(ALL_VALUE);
              setDeliveryChannelFilter(ALL_VALUE);
            }}
            filterSlot={
              <div className="flex flex-wrap items-center gap-2">
                <Select value={deliveryStatusFilter} onValueChange={setDeliveryStatusFilter}>
                  <SelectTrigger
                    className="h-9 w-36 text-xs"
                    aria-label="Filter deliveries by status"
                  >
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={ALL_VALUE}>All Statuses</SelectItem>
                    <SelectItem value={NotificationDeliveryStatus.DELIVERED}>Delivered</SelectItem>
                    <SelectItem value={NotificationDeliveryStatus.FAILED}>Failed</SelectItem>
                    <SelectItem value={NotificationDeliveryStatus.PENDING}>Pending</SelectItem>
                  </SelectContent>
                </Select>
                <Select value={deliveryChannelFilter} onValueChange={setDeliveryChannelFilter}>
                  <SelectTrigger
                    className="h-9 w-40 text-xs"
                    aria-label="Filter deliveries by channel"
                  >
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={ALL_VALUE}>All Channels</SelectItem>
                    <SelectItem value={NotificationChannel.IN_APP}>IN_APP</SelectItem>
                    <SelectItem value={NotificationChannel.LOCAL_SINK}>LOCAL_SINK</SelectItem>
                    <SelectItem value={NotificationChannel.EMAIL}>EMAIL</SelectItem>
                    <SelectItem value={NotificationChannel.WEBHOOK}>WEBHOOK</SelectItem>
                    <SelectItem value={NotificationChannel.SLACK}>SLACK</SelectItem>
                    <SelectItem value={NotificationChannel.TEAMS}>TEAMS</SelectItem>
                    <SelectItem value={NotificationChannel.PAGERDUTY}>PAGERDUTY</SelectItem>
                  </SelectContent>
                </Select>
              </div>
            }
            emptyIcon={<Send aria-hidden="true" className="h-6 w-6" />}
            emptyTitle="No channel deliveries recorded"
            noMatchesTitle="No channel deliveries match your current filter."
          />

          {deliveriesTotal > PAGE_SIZE ? (
            <div className="flex items-center justify-between text-xs text-muted-foreground">
              <span>
                Showing {deliveryOffset + 1}–{Math.min(deliveryOffset + PAGE_SIZE, deliveriesTotal)}{' '}
                of {deliveriesTotal}
              </span>
              <div className="flex items-center gap-2">
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-8 gap-1 text-xs"
                  disabled={deliveryOffset === 0 || deliveriesQuery.isFetching}
                  onClick={() =>
                    setDeliveryPagination({
                      scopeKey: deliveryScopeKey,
                      offset: Math.max(0, deliveryOffset - PAGE_SIZE),
                    })
                  }
                >
                  <ChevronLeft aria-hidden="true" className="h-3.5 w-3.5" />
                  Previous
                </Button>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-8 gap-1 text-xs"
                  disabled={
                    deliveryOffset + PAGE_SIZE >= deliveriesTotal || deliveriesQuery.isFetching
                  }
                  onClick={() =>
                    setDeliveryPagination({
                      scopeKey: deliveryScopeKey,
                      offset: deliveryOffset + PAGE_SIZE,
                    })
                  }
                >
                  Next
                  <ChevronRight aria-hidden="true" className="h-3.5 w-3.5" />
                </Button>
              </div>
            </div>
          ) : null}
        </TabsContent>

        <TabsContent value="rules" className="mt-4 space-y-4">
          <ApiProblemBanner
            problem={routesQuery.problem}
            titlePrefix="Unable to Load Alert Rules"
            onRetry={() => void routesQuery.refetch()}
          />

          <DataTable
            variant="grid"
            columns={ruleColumns}
            data={routes}
            getRowId={(r) => r.id}
            isLoading={routesQuery.isLoading}
            ariaLabel="Alert routing rules"
            toolbarRight={
              canAdmin ? (
                <Button
                  type="button"
                  size="sm"
                  className="gap-1.5"
                  onClick={() => {
                    setEditingRoute(null);
                    setRuleSheetOpen(true);
                  }}
                >
                  <Plus aria-hidden="true" className="h-3.5 w-3.5" />
                  <span>Add Alert Rule</span>
                </Button>
              ) : undefined
            }
            emptyIcon={<ShieldAlert aria-hidden="true" className="h-6 w-6" />}
            emptyTitle="No alert routing rules configured yet"
          />
        </TabsContent>

        <TabsContent value="preferences" className="mt-4 space-y-4">
          <ApiProblemBanner
            problem={prefsQuery.problem}
            titlePrefix="Unable to Load Preferences"
            onRetry={() => void prefsQuery.refetch()}
          />

          <FormSection title="Personal Alert Preferences">
            <DataTable
              variant="grid"
              maxHeight="none"
              columns={preferenceColumns}
              data={knownEventRows}
              getRowId={(r) => r.eventType}
              isLoading={prefsQuery.isLoading || routesQuery.isLoading}
              ariaLabel="Personal alert preferences"
              emptyIcon={<Sliders aria-hidden="true" className="h-6 w-6" />}
              emptyTitle="No alert categories available"
            />
          </FormSection>
        </TabsContent>
      </Tabs>

      <AuditedActionDialog
        open={retryTarget !== null}
        onOpenChange={(open) => {
          if (!open) setRetryTarget(null);
        }}
        title="Retry Failed Channel Delivery"
        description={`Re-dispatch ${retryTarget?.channel ?? ''} delivery for "${retryTarget?.routeName ?? ''}".`}
        targetLabel="Delivery ID"
        targetId={retryTarget?.id ?? ''}
        confirmLabel="Confirm Retry"
        isPending={retryDelivery.isPending}
        problem={retryProblem}
        onConfirm={handleConfirmRetry}
      />

      <ConfirmActionDialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open) {
            setDeleteProblem(null);
            setDeleteTarget(null);
          }
        }}
        title="Delete Alert Rule"
        description={
          <>
            Are you sure you want to delete alert rule{' '}
            <strong className="text-foreground">{deleteTarget?.name}</strong> (
            <span className="font-mono">{deleteTarget?.eventType}</span> →{' '}
            <span className="font-mono">{deleteTarget?.channel}</span>)? Historical delivery audit
            logs remain preserved.
          </>
        }
        confirmLabel="Confirm Delete"
        pendingLabel="Deleting…"
        isPending={deleteRoute.isPending}
        errorMessage={deleteProblem?.message ?? null}
        onConfirm={() => void handleConfirmDeleteRoute()}
      >
        {deleteTarget?.nonSuppressible ? (
          <p className="rounded-md border border-status-critical-border bg-status-critical-bg px-3 py-2 text-xs text-status-critical-fg">
            Warning: This rule is marked <strong>Non-Suppressible</strong> (safety-critical outage /
            operational policy).
          </p>
        ) : null}
      </ConfirmActionDialog>

      <SendTestAlertDialog open={testModalOpen} onOpenChange={setTestModalOpen} />

      <AlertRuleSheet
        open={ruleSheetOpen}
        editingRoute={editingRoute}
        onOpenChange={setRuleSheetOpen}
      />
    </div>
  );
}
