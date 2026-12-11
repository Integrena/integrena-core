import {
  type ApiProblem,
  Badge,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  Input,
  Label,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
  Switch,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
  Textarea,
} from '@integrena/ui';
import {
  Bell,
  Check,
  CheckCheck,
  ChevronLeft,
  ChevronRight,
  ExternalLink,
  Pencil,
  Plus,
  RefreshCw,
  RotateCcw,
  Send,
  ShieldAlert,
  Sliders,
  Trash2,
} from 'lucide-react';
import React, { useId, useState } from 'react';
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
  useSendTestNotification,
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
  NotificationDeliveryStatus,
  type NotificationDeliveryStatusValue,
  type NotificationDeliveryItem,
  type NotificationRouteItem,
  NotificationSeverity,
  type NotificationSeverityValue,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  parseCockpitDeepLink,
} from '../shared';

export interface NotificationsPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

const ALL_VALUE = '__ALL__';
const PAGE_SIZE = 25;

const SECRET_URL_CHANNELS: readonly NotificationChannelValue[] = [
  NotificationChannel.SLACK,
  NotificationChannel.TEAMS,
  NotificationChannel.PAGERDUTY,
];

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

function parseSeverity(value: string): NotificationSeverityValue | undefined {
  return SEVERITY_VALUES.find((v) => v === value);
}

function parseCategory(value: string): AlertCategoryValue | undefined {
  return CATEGORY_VALUES.find((v) => v === value);
}

function parseDeliveryStatus(value: string): NotificationDeliveryStatusValue | undefined {
  return DELIVERY_STATUS_VALUES.find((v) => v === value);
}

function parseChannel(value: string): NotificationChannelValue | undefined {
  return CHANNEL_VALUES.find((v) => v === value);
}

function parseStrictNonNegativeInt(raw: string): number {
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return Number.NaN;
  return Number(trimmed);
}

function formatTs(iso: string | null): string {
  if (!iso) return '—';
  const parsed = new Date(iso);
  return Number.isNaN(parsed.getTime()) ? iso : parsed.toLocaleString();
}

function severityBadgeVariant(
  severity: NotificationSeverityValue,
): 'default' | 'secondary' | 'destructive' | 'outline' {
  switch (severity) {
    case NotificationSeverity.CRITICAL:
      return 'destructive';
    case NotificationSeverity.HIGH:
      return 'default';
    case NotificationSeverity.WARNING:
      return 'secondary';
    default:
      return 'outline';
  }
}

function deliveryStatusVariant(
  status: NotificationDeliveryStatusValue,
): 'default' | 'secondary' | 'destructive' | 'outline' {
  switch (status) {
    case NotificationDeliveryStatus.DELIVERED:
      return 'default';
    case NotificationDeliveryStatus.FAILED:
      return 'destructive';
    case NotificationDeliveryStatus.PENDING:
      return 'secondary';
    default:
      return 'outline';
  }
}

export function NotificationsPage({ onNavigate }: NotificationsPageProps): React.JSX.Element {
  const { capabilities, orgUnitId, subject } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);

  const unreadOnlySwitchId = useId();
  const ruleNonSuppressibleId = useId();
  const ruleEnabledId = useId();
  const smtpUseTlsId = useId();
  const testSeveritySelectId = useId();
  const ruleChannelSelectId = useId();
  const ruleSeveritySelectId = useId();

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

  // Modals
  const [retryTarget, setRetryTarget] = useState<NotificationDeliveryItem | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<NotificationRouteItem | null>(null);
  const [deleteProblem, setDeleteProblem] = useState<ApiProblem | null>(null);
  const [testModalOpen, setTestModalOpen] = useState<boolean>(false);
  const [testProblem, setTestProblem] = useState<ApiProblem | null>(null);
  const [testValidationError, setTestValidationError] = useState<string | null>(null);
  const [testEventType, setTestEventType] = useState<string>('energy.outage.escalated');
  const [testSeverity, setTestSeverity] = useState<NotificationSeverityValue>(
    NotificationSeverity.HIGH,
  );
  const [testTitle, setTestTitle] = useState<string>('Test Operational Alert');
  const [testSummary, setTestSummary] = useState<string>(
    'Operator-triggered test alert from Operations Cockpit.',
  );

  // Rule Create/Edit dialog state
  const [ruleModalOpen, setRuleModalOpen] = useState<boolean>(false);
  const [editingRouteId, setEditingRouteId] = useState<string | null>(null);
  const [editingOriginalChannel, setEditingOriginalChannel] =
    useState<NotificationChannelValue | null>(null);
  const [editingOriginalChannelConfig, setEditingOriginalChannelConfig] = useState<
    Readonly<Record<string, unknown>>
  >({});
  const [ruleName, setRuleName] = useState<string>('');
  const [ruleEventType, setRuleEventType] = useState<string>('energy.outage.escalated');
  const [ruleChannel, setRuleChannel] = useState<NotificationChannelValue>(
    NotificationChannel.IN_APP,
  );
  const [ruleSeverity, setRuleSeverity] = useState<NotificationSeverityValue>(
    NotificationSeverity.HIGH,
  );
  const [ruleAudiences, setRuleAudiences] = useState<string>('*');
  const [ruleEndpointUrl, setRuleEndpointUrl] = useState<string>('');
  const [ruleSecretRef, setRuleSecretRef] = useState<string>('');
  const [ruleCooldown, setRuleCooldown] = useState<string>('900');
  const [ruleNonSuppressible, setRuleNonSuppressible] = useState<boolean>(false);
  const [ruleEnabled, setRuleEnabled] = useState<boolean>(true);
  const [smtpHost, setSmtpHost] = useState<string>('');
  const [smtpPort, setSmtpPort] = useState<string>('587');
  const [smtpFromAddress, setSmtpFromAddress] = useState<string>('alerts@localhost');
  const [smtpToAddresses, setSmtpToAddresses] = useState<string>('');
  const [smtpUsername, setSmtpUsername] = useState<string>('');
  const [smtpUseTls, setSmtpUseTls] = useState<boolean>(true);
  const [ruleValidationError, setRuleValidationError] = useState<string | null>(null);

  const inboxQuery = useNotificationInbox({
    severity: severityFilter === ALL_VALUE ? undefined : parseSeverity(severityFilter),
    category: categoryFilter === ALL_VALUE ? undefined : parseCategory(categoryFilter),
    unreadOnly,
    search: debouncedInboxSearch || undefined,
    limit: PAGE_SIZE,
    offset: inboxOffset,
  });
  const deliveriesQuery = useNotificationDeliveries({
    status:
      deliveryStatusFilter === ALL_VALUE ? undefined : parseDeliveryStatus(deliveryStatusFilter),
    channel:
      deliveryChannelFilter === ALL_VALUE ? undefined : parseChannel(deliveryChannelFilter),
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
  const sendTest = useSendTestNotification();
  const updatePref = useUpdateNotificationPreference();

  const inboxItems = inboxQuery.data?.items ?? [];
  const inboxTotal = inboxQuery.data?.total ?? 0;
  const unreadCount = inboxQuery.data?.unreadCount ?? 0;
  const deliveries = deliveriesQuery.data?.items ?? [];
  const deliveriesTotal = deliveriesQuery.data?.total ?? 0;
  const routes = routesQuery.data ?? [];
  const prefs = prefsQuery.data ?? [];

  const openCreateRuleModal = () => {
    upsertRoute.reset();
    setEditingRouteId(null);
    setEditingOriginalChannel(null);
    setEditingOriginalChannelConfig({});
    setRuleName('');
    setRuleEventType('energy.outage.escalated');
    setRuleChannel(NotificationChannel.IN_APP);
    setRuleSeverity(NotificationSeverity.HIGH);
    setRuleAudiences('*');
    setRuleEndpointUrl('');
    setRuleSecretRef('');
    setRuleCooldown('900');
    setRuleNonSuppressible(false);
    setRuleEnabled(true);
    setSmtpHost('');
    setSmtpPort('587');
    setSmtpFromAddress('alerts@localhost');
    setSmtpToAddresses('');
    setSmtpUsername('');
    setSmtpUseTls(true);
    setRuleValidationError(null);
    setRuleModalOpen(true);
  };

  const openEditRuleModal = (route: NotificationRouteItem) => {
    upsertRoute.reset();
    const cfg = route.channelConfig;
    setEditingRouteId(route.id);
    setEditingOriginalChannel(route.channel);
    setEditingOriginalChannelConfig(route.channelConfig);
    setRuleName(route.name);
    setRuleEventType(route.eventType);
    setRuleChannel(route.channel);
    setRuleSeverity(route.minSeverity);
    setRuleAudiences(route.targetAudiences.join(', '));
    setRuleEndpointUrl(route.endpointUrl ?? '');
    setRuleSecretRef(route.secretRef ?? '');
    setRuleCooldown(String(route.cooldownSeconds));
    setRuleNonSuppressible(route.nonSuppressible);
    setRuleEnabled(route.enabled);
    setSmtpHost(typeof cfg.smtp_host === 'string' ? cfg.smtp_host : '');
    setSmtpPort(typeof cfg.smtp_port === 'number' ? String(cfg.smtp_port) : '587');
    setSmtpFromAddress(
      typeof cfg.from_address === 'string' ? cfg.from_address : 'alerts@localhost',
    );
    setSmtpToAddresses(
      Array.isArray(cfg.to_addresses)
        ? cfg.to_addresses.filter((v): v is string => typeof v === 'string').join(', ')
        : '',
    );
    setSmtpUsername(typeof cfg.smtp_username === 'string' ? cfg.smtp_username : '');
    setSmtpUseTls(typeof cfg.use_tls === 'boolean' ? cfg.use_tls : true);
    setRuleValidationError(null);
    setRuleModalOpen(true);
  };

  const handleSaveRule = async () => {
    const trimmedName = ruleName.trim();
    const trimmedEvent = ruleEventType.trim();
    if (!trimmedName || !trimmedEvent) {
      setRuleValidationError('Rule Name and Event Type are required.');
      return;
    }

    const parsedCooldown = parseStrictNonNegativeInt(ruleCooldown);
    if (Number.isNaN(parsedCooldown) || parsedCooldown < 0 || parsedCooldown > 86_400) {
      setRuleValidationError('Cooldown must be a whole number between 0 and 86400 seconds.');
      return;
    }

    const isSecretUrlChannel = SECRET_URL_CHANNELS.includes(ruleChannel);
    const channelSupportsSecret =
      isSecretUrlChannel ||
      ruleChannel === NotificationChannel.WEBHOOK ||
      ruleChannel === NotificationChannel.EMAIL;
    const trimmedSecretRef = channelSupportsSecret ? ruleSecretRef.trim() : '';
    const trimmedEndpoint = ruleEndpointUrl.trim();
    let channelConfig: Record<string, unknown> =
      editingRouteId && editingOriginalChannel === ruleChannel
        ? { ...editingOriginalChannelConfig }
        : {};

    if (isSecretUrlChannel && !trimmedSecretRef) {
      setRuleValidationError(
        `${ruleChannel} requires a mounted secret_store key in Secret Reference.`,
      );
      return;
    }

    if (ruleChannel === NotificationChannel.WEBHOOK) {
      if (!trimmedEndpoint || !trimmedSecretRef) {
        setRuleValidationError(
          'WEBHOOK rules require both a target HTTPS Endpoint URL and an HMAC Secret Reference.',
        );
        return;
      }
      try {
        const parsedUrl = new URL(trimmedEndpoint);
        if (parsedUrl.protocol !== 'https:') {
          setRuleValidationError('WEBHOOK Endpoint URL must use the https:// scheme.');
          return;
        }
      } catch {
        setRuleValidationError('Enter a valid https:// Webhook Endpoint URL.');
        return;
      }
    }

    if (ruleChannel === NotificationChannel.EMAIL) {
      const cleanedHost = smtpHost.trim();
      const parsedPort = parseStrictNonNegativeInt(smtpPort);
      const recipients = smtpToAddresses
        .split(',')
        .map((addr) => addr.trim())
        .filter((addr) => addr.length > 0);
      if (!cleanedHost) {
        setRuleValidationError('EMAIL rules require an SMTP Host (e.g., smtp.example.internal).');
        return;
      }
      if (Number.isNaN(parsedPort) || parsedPort < 1 || parsedPort > 65535) {
        setRuleValidationError('SMTP Port must be a whole number between 1 and 65535.');
        return;
      }
      if (recipients.length === 0) {
        setRuleValidationError('EMAIL rules require at least one recipient email address.');
        return;
      }
      channelConfig = {
        smtp_host: cleanedHost,
        smtp_port: parsedPort,
        from_address: smtpFromAddress.trim() || 'alerts@localhost',
        to_addresses: recipients,
        use_tls: smtpUseTls,
        ...(smtpUsername.trim() ? { smtp_username: smtpUsername.trim() } : {}),
      };
    }

    setRuleValidationError(null);
    const audiences = ruleAudiences
      .split(',')
      .map((item) => item.trim())
      .filter((item) => item.length > 0);

    try {
      const res = await upsertRoute.mutateAsync({
        routeId: editingRouteId ?? undefined,
        name: trimmedName,
        eventType: trimmedEvent,
        channel: ruleChannel,
        minSeverity: ruleSeverity,
        targetAudiences: audiences.length > 0 ? audiences : ['*'],
        endpointUrl:
          ruleChannel === NotificationChannel.WEBHOOK ? trimmedEndpoint || null : null,
        secretRef: trimmedSecretRef || null,
        channelConfig,
        cooldownSeconds: parsedCooldown,
        nonSuppressible: ruleNonSuppressible,
        enabled: ruleEnabled,
      });
      if (res.ok) {
        setRuleModalOpen(false);
      }
    } catch (error) {
      setRuleValidationError(
        error instanceof Error ? error.message : 'Unable to save alert rule.',
      );
    }
  };

  const handleToggleRouteEnabled = (route: NotificationRouteItem, nextEnabled: boolean) => {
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
  };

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

  const handleConfirmSendTest = async () => {
    const trimmedEvent = testEventType.trim();
    if (!trimmedEvent) {
      setTestValidationError('Event Type is required.');
      return;
    }
    setTestValidationError(null);
    setTestProblem(null);
    try {
      const res = await sendTest.mutateAsync({
        eventType: trimmedEvent,
        severity: testSeverity,
        title: testTitle.trim() || 'Test Operational Alert',
        summary: testSummary.trim() || 'Operator-triggered test alert.',
      });
      if (res.ok) {
        setTestModalOpen(false);
      } else {
        setTestProblem(res.error);
      }
    } catch (error) {
      setTestProblem({
        code: 'NETWORK_FAILURE',
        status: 0,
        message: error instanceof Error ? error.message : 'Unable to dispatch test alert.',
      });
    }
  };

  const knownEventTypes = Array.from(
    new Set([
      ...DEFAULT_EVENT_TYPES,
      ...routes.map((r) => r.eventType),
      ...prefs.map((p) => p.eventType),
    ]),
  ).sort();

  const prefMap = new Map<string, boolean>();
  for (const p of prefs) {
    prefMap.set(`${p.eventType}::${p.channel}`, p.enabled);
  }

  const ruleProblem =
    upsertRoute.data && !upsertRoute.data.ok ? upsertRoute.data.error : null;
  const retryProblem =
    retryDelivery.data && !retryDelivery.data.ok ? retryDelivery.data.error : null;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Notifications & Alert Rules"
        description="Operational alert inbox, storm-safe channel delivery audit log, routing rules, and user preferences."
        actions={
          <div className="flex items-center gap-2">
            {canAdmin ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="gap-1.5"
                onClick={() => {
                  setTestProblem(null);
                  setTestValidationError(null);
                  setTestModalOpen(true);
                }}
              >
                <Send aria-hidden="true" className="h-3.5 w-3.5" />
                Send Test Alert
              </Button>
            ) : null}
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="gap-1.5"
              onClick={() => {
                void inboxQuery.refetch();
                void deliveriesQuery.refetch();
                void routesQuery.refetch();
                void prefsQuery.refetch();
              }}
            >
              <RefreshCw aria-hidden="true" className="h-3.5 w-3.5" />
              Refresh
            </Button>
          </div>
        }
      />

      <Tabs defaultValue="inbox" className="space-y-4">
        <TabsList>
          <TabsTrigger value="inbox" className="gap-1.5">
            <Bell aria-hidden="true" className="h-3.5 w-3.5" />
            Inbox {unreadCount > 0 ? `(${unreadCount})` : ''}
          </TabsTrigger>
          <TabsTrigger value="deliveries" className="gap-1.5">
            <Send aria-hidden="true" className="h-3.5 w-3.5" />
            Delivery Log ({deliveriesTotal})
          </TabsTrigger>
          <TabsTrigger value="rules" className="gap-1.5">
            <ShieldAlert aria-hidden="true" className="h-3.5 w-3.5" />
            Alert Rules ({routes.length})
          </TabsTrigger>
          <TabsTrigger value="preferences" className="gap-1.5">
            <Sliders aria-hidden="true" className="h-3.5 w-3.5" />
            My Preferences
          </TabsTrigger>
        </TabsList>

        {/* Tab 1: Operational Inbox */}
        <TabsContent value="inbox" className="space-y-4">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex flex-wrap items-center gap-3">
              <Select value={severityFilter} onValueChange={setSeverityFilter}>
                <SelectTrigger className="h-9 w-40 text-xs" aria-label="Filter inbox by severity">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={ALL_VALUE}>All Severities</SelectItem>
                  <SelectItem value={NotificationSeverity.CRITICAL}>Critical</SelectItem>
                  <SelectItem value={NotificationSeverity.HIGH}>High</SelectItem>
                  <SelectItem value={NotificationSeverity.WARNING}>Warning</SelectItem>
                  <SelectItem value={NotificationSeverity.INFO}>Info</SelectItem>
                </SelectContent>
              </Select>
              <Select value={categoryFilter} onValueChange={setCategoryFilter}>
                <SelectTrigger className="h-9 w-40 text-xs" aria-label="Filter inbox by category">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={ALL_VALUE}>All Categories</SelectItem>
                  <SelectItem value={AlertCategory.OUTAGE}>Outage</SelectItem>
                  <SelectItem value={AlertCategory.DATA_QUALITY}>Data Quality</SelectItem>
                  <SelectItem value={AlertCategory.SYNC}>Sync</SelectItem>
                  <SelectItem value={AlertCategory.REPLAY}>Replay</SelectItem>
                  <SelectItem value={AlertCategory.SECURITY}>Security</SelectItem>
                  <SelectItem value={AlertCategory.SYSTEM}>System</SelectItem>
                </SelectContent>
              </Select>
              <Input
                value={inboxSearch}
                onChange={(e) => setInboxSearch(e.target.value)}
                placeholder="Search alerts, event type, correlation ID…"
                aria-label="Search inbox alerts"
                className="h-9 w-64 text-xs"
              />
              <div className="flex items-center gap-2 text-xs text-muted-foreground">
                <Switch
                  id={unreadOnlySwitchId}
                  checked={unreadOnly}
                  onCheckedChange={setUnreadOnly}
                />
                <Label htmlFor={unreadOnlySwitchId} className="cursor-pointer text-xs font-normal">
                  Unread only
                </Label>
              </div>
            </div>
            {unreadCount > 0 ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="gap-1.5 text-xs"
                disabled={markAllRead.isPending}
                onClick={() => markAllRead.mutate()}
              >
                <CheckCheck aria-hidden="true" className="h-3.5 w-3.5" />
                Mark all read
              </Button>
            ) : null}
          </div>

          <ApiProblemBanner
            problem={inboxQuery.problem}
            titlePrefix="Unable to Load Inbox"
            onRetry={() => void inboxQuery.refetch()}
          />

          <div className="space-y-2.5">
            {inboxQuery.isLoading ? (
              <div className="space-y-2">
                <Skeleton className="h-20 w-full" />
                <Skeleton className="h-20 w-full" />
              </div>
            ) : inboxItems.length === 0 ? (
              <Card>
                <CardContent className="p-8 text-center text-sm text-muted-foreground">
                  No operational alerts match your current filter.
                </CardContent>
              </Card>
            ) : (
              inboxItems.map((item) => {
                const deepTarget = parseCockpitDeepLink(item.deepLinkPath);
                return (
                  <Card
                    key={item.id}
                    className={item.isRead ? 'opacity-80' : 'border-primary/40 bg-accent/10'}
                  >
                    <CardContent className="flex flex-col gap-3 p-4 sm:flex-row sm:items-start sm:justify-between">
                      <div className="min-w-0 flex-1 space-y-1">
                        <div className="flex flex-wrap items-center gap-2">
                          <Badge variant={severityBadgeVariant(item.severity)}>
                            {item.severity}
                          </Badge>
                          <Badge variant="outline" className="text-[10px]">
                            {item.category}
                          </Badge>
                          <span className="font-mono text-[11px] text-muted-foreground">
                            {item.eventType}
                          </span>
                          {item.suppressedCount > 0 ? (
                            <Badge variant="secondary" className="text-[10px]">
                              +{item.suppressedCount} coalesced during cooldown
                            </Badge>
                          ) : null}
                        </div>
                        <p className="text-sm font-semibold text-foreground">{item.title}</p>
                        <p className="text-xs text-muted-foreground">{item.body}</p>
                        <p className="text-[11px] text-muted-foreground">
                          {formatTs(item.createdAt)} · Source: {item.sourceService}
                          {item.acknowledgedAt
                            ? ` · Acknowledged ${formatTs(item.acknowledgedAt)}`
                            : ''}
                        </p>
                      </div>
                      <div className="flex shrink-0 flex-wrap items-center gap-1.5">
                        {deepTarget ? (
                          <Button
                            type="button"
                            variant="outline"
                            size="sm"
                            className="h-7 gap-1 text-xs"
                            onClick={() => onNavigate(deepTarget)}
                          >
                            <ExternalLink aria-hidden="true" className="h-3 w-3" />
                            Inspect
                          </Button>
                        ) : null}
                        {!item.isRead ? (
                          <Button
                            type="button"
                            variant="ghost"
                            size="sm"
                            className="h-7 gap-1 text-xs"
                            disabled={markRead.isPending && markRead.variables === item.id}
                            onClick={() => markRead.mutate(item.id)}
                          >
                            <Check aria-hidden="true" className="h-3 w-3" />
                            Read
                          </Button>
                        ) : null}
                        {!item.acknowledgedAt ? (
                          <Button
                            type="button"
                            variant="secondary"
                            size="sm"
                            className="h-7 text-xs"
                            disabled={acknowledge.isPending && acknowledge.variables === item.id}
                            onClick={() => acknowledge.mutate(item.id)}
                          >
                            Acknowledge
                          </Button>
                        ) : null}
                      </div>
                    </CardContent>
                  </Card>
                );
              })
            )}
          </div>

          {inboxTotal > PAGE_SIZE ? (
            <div className="flex items-center justify-between text-xs text-muted-foreground">
              <span>
                Showing {inboxOffset + 1}–{Math.min(inboxOffset + PAGE_SIZE, inboxTotal)} of{' '}
                {inboxTotal}
              </span>
              <div className="flex items-center gap-2">
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-8 gap-1 text-xs"
                  disabled={inboxOffset === 0 || inboxQuery.isFetching}
                  onClick={() =>
                    setInboxPagination({
                      scopeKey: inboxScopeKey,
                      offset: Math.max(0, inboxOffset - PAGE_SIZE),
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
                  disabled={inboxOffset + PAGE_SIZE >= inboxTotal || inboxQuery.isFetching}
                  onClick={() =>
                    setInboxPagination({
                      scopeKey: inboxScopeKey,
                      offset: inboxOffset + PAGE_SIZE,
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

        {/* Tab 2: External Channel Delivery Log */}
        <TabsContent value="deliveries" className="space-y-4">
          <div className="flex flex-wrap items-center gap-3">
            <Select value={deliveryStatusFilter} onValueChange={setDeliveryStatusFilter}>
              <SelectTrigger className="h-9 w-40 text-xs" aria-label="Filter deliveries by status">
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
              <SelectTrigger className="h-9 w-44 text-xs" aria-label="Filter deliveries by channel">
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

          <ApiProblemBanner
            problem={deliveriesQuery.problem}
            titlePrefix="Unable to Load Delivery Log"
            onRetry={() => void deliveriesQuery.refetch()}
          />

          <Card>
            <CardContent className="p-0">
              {deliveriesQuery.isLoading ? (
                <div className="space-y-2 p-4">
                  <Skeleton className="h-8 w-full" />
                  <Skeleton className="h-8 w-full" />
                </div>
              ) : deliveries.length === 0 ? (
                <div className="p-8 text-center text-sm text-muted-foreground">
                  No channel deliveries match your current filter.
                </div>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Route</TableHead>
                      <TableHead>Channel</TableHead>
                      <TableHead>Status</TableHead>
                      <TableHead>HTTP</TableHead>
                      <TableHead>Attempts</TableHead>
                      <TableHead>Error</TableHead>
                      <TableHead className="text-right">Action</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {deliveries.map((d) => (
                      <TableRow key={d.id}>
                        <TableCell className="text-xs font-medium">{d.routeName}</TableCell>
                        <TableCell>
                          <Badge variant="outline" className="font-mono text-[10px]">
                            {d.channel}
                          </Badge>
                        </TableCell>
                        <TableCell>
                          <Badge variant={deliveryStatusVariant(d.status)}>{d.status}</Badge>
                        </TableCell>
                        <TableCell className="font-mono text-xs">{d.httpStatus ?? '—'}</TableCell>
                        <TableCell className="font-mono text-xs">{d.attemptCount}</TableCell>
                        <TableCell className="max-w-[260px] truncate text-xs text-muted-foreground">
                          {d.errorMessage ?? d.errorCode ?? '—'}
                        </TableCell>
                        <TableCell className="text-right">
                          {d.status === NotificationDeliveryStatus.FAILED &&
                          d.channel !== NotificationChannel.IN_APP ? (
                            <Button
                              type="button"
                              variant="outline"
                              size="sm"
                              className="h-7 gap-1 text-xs"
                              disabled={!canOperate}
                              onClick={() => {
                                retryDelivery.reset();
                                setRetryTarget(d);
                              }}
                            >
                              <RotateCcw aria-hidden="true" className="h-3 w-3" />
                              Retry
                            </Button>
                          ) : null}
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>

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

        {/* Tab 3: Alert Routing Rules */}
        <TabsContent value="rules" className="space-y-4">
          <div className="flex items-center justify-between">
            <p className="text-xs text-muted-foreground">
              Secret-bearing URLs (Slack, Teams, PagerDuty) are always resolved from{' '}
              <code className="font-mono">secret_store</code> via <code className="font-mono">secret_ref</code>—never
              stored in PostgreSQL.
            </p>
            {canAdmin ? (
              <Button
                type="button"
                size="sm"
                className="gap-1.5"
                onClick={openCreateRuleModal}
              >
                <Plus aria-hidden="true" className="h-3.5 w-3.5" />
                Add Alert Rule
              </Button>
            ) : null}
          </div>

          <ApiProblemBanner
            problem={routesQuery.problem}
            titlePrefix="Unable to Load Alert Rules"
            onRetry={() => void routesQuery.refetch()}
          />

          <Card>
            <CardContent className="p-0">
              {routesQuery.isLoading ? (
                <div className="space-y-2 p-4">
                  <Skeleton className="h-8 w-full" />
                  <Skeleton className="h-8 w-full" />
                </div>
              ) : routes.length === 0 ? (
                <div className="p-8 text-center text-sm text-muted-foreground">
                  No alert routing rules configured yet.
                </div>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Rule Name</TableHead>
                      <TableHead>Event Type</TableHead>
                      <TableHead>Channel</TableHead>
                      <TableHead>Min Severity</TableHead>
                      <TableHead>Cooldown</TableHead>
                      <TableHead>Enabled</TableHead>
                      <TableHead>Policy</TableHead>
                      {canAdmin ? <TableHead className="text-right">Actions</TableHead> : null}
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {routes.map((r) => (
                      <TableRow key={r.id}>
                        <TableCell className="text-xs font-medium">{r.name}</TableCell>
                        <TableCell className="font-mono text-xs">{r.eventType}</TableCell>
                        <TableCell>
                          <Badge variant="outline" className="font-mono text-[10px]">
                            {r.channel}
                          </Badge>
                        </TableCell>
                        <TableCell>
                          <Badge variant={severityBadgeVariant(r.minSeverity)}>
                            {r.minSeverity}
                          </Badge>
                        </TableCell>
                        <TableCell className="font-mono text-xs">{r.cooldownSeconds}s</TableCell>
                        <TableCell>
                          <Switch
                            aria-label={`Toggle rule ${r.name}`}
                            checked={r.enabled}
                            disabled={!canAdmin || upsertRoute.isPending}
                            onCheckedChange={(checked) => handleToggleRouteEnabled(r, checked)}
                          />
                        </TableCell>
                        <TableCell>
                          {r.nonSuppressible ? (
                            <Badge variant="destructive" className="text-[10px]">
                              Non-Suppressible
                            </Badge>
                          ) : (
                            <Badge variant="secondary" className="text-[10px]">
                              Standard
                            </Badge>
                          )}
                        </TableCell>
                        {canAdmin ? (
                          <TableCell className="text-right">
                            <div className="flex items-center justify-end gap-1">
                              <Button
                                type="button"
                                variant="ghost"
                                size="sm"
                                className="h-7 px-2"
                                aria-label={`Edit rule ${r.name}`}
                                onClick={() => openEditRuleModal(r)}
                              >
                                <Pencil aria-hidden="true" className="h-3.5 w-3.5" />
                              </Button>
                              <Button
                                type="button"
                                variant="ghost"
                                size="sm"
                                className="h-7 px-2 text-destructive hover:text-destructive"
                                aria-label={`Delete rule ${r.name}`}
                                onClick={() => {
                                  setDeleteProblem(null);
                                  setDeleteTarget(r);
                                }}
                              >
                                <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
                              </Button>
                            </div>
                          </TableCell>
                        ) : null}
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>
        </TabsContent>

        {/* Tab 4: My Preferences */}
        <TabsContent value="preferences" className="space-y-4">
          <ApiProblemBanner
            problem={prefsQuery.problem}
            titlePrefix="Unable to Load Preferences"
            onRetry={() => void prefsQuery.refetch()}
          />

          <Card>
            <CardHeader>
              <CardTitle className="text-sm">Personal Alert Preferences</CardTitle>
            </CardHeader>
            <CardContent className="space-y-3">
              <p className="text-xs text-muted-foreground">
                Control which operational events notify you per channel. Rules marked{' '}
                <strong>Non-Suppressible</strong> by utility policy cannot be muted.
              </p>
              {prefsQuery.isLoading || routesQuery.isLoading ? (
                <div className="space-y-2">
                  <Skeleton className="h-12 w-full" />
                  <Skeleton className="h-12 w-full" />
                </div>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Event Type</TableHead>
                      {PREFERENCE_CHANNELS.map((ch) => (
                        <TableHead key={ch} className="text-center">
                          {ch}
                        </TableHead>
                      ))}
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {knownEventTypes.map((eventType) => (
                      <TableRow key={eventType}>
                        <TableCell className="font-mono text-xs font-medium">{eventType}</TableCell>
                        {PREFERENCE_CHANNELS.map((channel) => {
                          const isMandatory = routes.some(
                            (r) =>
                              r.enabled &&
                              r.eventType === eventType &&
                              r.channel === channel &&
                              r.nonSuppressible,
                          );
                          const isEnabled =
                            isMandatory || (prefMap.get(`${eventType}::${channel}`) ?? true);
                          return (
                            <TableCell key={`${eventType}-${channel}`} className="text-center">
                              <div className="inline-flex items-center gap-2">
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
                                    className="text-[10px]"
                                    title="Locked by non-suppressible safety policy"
                                  >
                                    Mandatory
                                  </Badge>
                                ) : null}
                              </div>
                            </TableCell>
                          );
                        })}
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>
        </TabsContent>
      </Tabs>

      {/* Retry Delivery Audited Dialog */}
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

      {/* Delete Rule Destructive Confirmation Dialog */}
      <Dialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open && !deleteRoute.isPending) {
            setDeleteProblem(null);
            setDeleteTarget(null);
          }
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>Delete Alert Rule</DialogTitle>
            <DialogDescription>
              Are you sure you want to delete alert rule{' '}
              <strong className="text-foreground">{deleteTarget?.name}</strong> (
              <span className="font-mono">{deleteTarget?.eventType}</span> →{' '}
              <span className="font-mono">{deleteTarget?.channel}</span>)? Historical delivery audit
              logs remain preserved.
            </DialogDescription>
          </DialogHeader>
          <ApiProblemBanner problem={deleteProblem} titlePrefix="Unable to Delete Alert Rule" />
          {deleteTarget?.nonSuppressible ? (
            <p className="rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
              Warning: This rule is marked <strong>Non-Suppressible</strong> (safety-critical storm
              / operational policy).
            </p>
          ) : null}
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={deleteRoute.isPending}
              onClick={() => setDeleteTarget(null)}
            >
              Cancel
            </Button>
            <Button
              type="button"
              variant="destructive"
              disabled={deleteRoute.isPending}
              onClick={() => void handleConfirmDeleteRoute()}
            >
              {deleteRoute.isPending ? 'Deleting…' : 'Confirm Delete'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Send Test Alert Dialog */}
      <Dialog
        open={testModalOpen}
        onOpenChange={(open) => {
          if (!open && !sendTest.isPending) {
            setTestProblem(null);
            setTestValidationError(null);
            setTestModalOpen(false);
          }
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>Send Test Operational Alert</DialogTitle>
            <DialogDescription>
              Dispatches a real end-to-end Temporal notification workflow matching active alert
              rules. Recorded in the operator audit log.
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3 py-1">
            <ApiProblemBanner problem={testProblem} titlePrefix="Unable to Dispatch Test Alert" />
            {testValidationError ? (
              <p role="alert" className="rounded-md bg-destructive/10 px-3 py-2 text-xs text-destructive">
                {testValidationError}
              </p>
            ) : null}
            <div className="space-y-1">
              <Label htmlFor="test-event-type">Event Type</Label>
              <Input
                id="test-event-type"
                maxLength={128}
                value={testEventType}
                onChange={(e) => {
                  setTestEventType(e.target.value);
                  if (testValidationError) setTestValidationError(null);
                }}
              />
            </div>
            <div className="space-y-1">
              <Label htmlFor={testSeveritySelectId}>Severity</Label>
              <Select
                value={testSeverity}
                onValueChange={(v) => {
                  const parsed = parseSeverity(v);
                  if (parsed) setTestSeverity(parsed);
                }}
              >
                <SelectTrigger id={testSeveritySelectId} aria-label="Test alert severity">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={NotificationSeverity.INFO}>INFO</SelectItem>
                  <SelectItem value={NotificationSeverity.WARNING}>WARNING</SelectItem>
                  <SelectItem value={NotificationSeverity.HIGH}>HIGH</SelectItem>
                  <SelectItem value={NotificationSeverity.CRITICAL}>CRITICAL</SelectItem>
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1">
              <Label htmlFor="test-alert-title">Title</Label>
              <Input
                id="test-alert-title"
                maxLength={200}
                value={testTitle}
                onChange={(e) => setTestTitle(e.target.value)}
              />
            </div>
            <div className="space-y-1">
              <Label htmlFor="test-alert-summary">Summary</Label>
              <Textarea
                id="test-alert-summary"
                rows={2}
                maxLength={500}
                value={testSummary}
                onChange={(e) => setTestSummary(e.target.value)}
              />
            </div>
          </div>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={sendTest.isPending}
              onClick={() => setTestModalOpen(false)}
            >
              Cancel
            </Button>
            <Button
              type="button"
              disabled={sendTest.isPending || testEventType.trim().length === 0}
              onClick={() => void handleConfirmSendTest()}
            >
              {sendTest.isPending ? 'Dispatching…' : 'Dispatch Test Alert'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Create / Edit Alert Rule Dialog */}
      <Dialog
        open={ruleModalOpen}
        onOpenChange={(open) => {
          if (!open && !upsertRoute.isPending) setRuleModalOpen(false);
        }}
      >
        <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>{editingRouteId ? 'Edit Alert Rule' : 'Add Alert Rule'}</DialogTitle>
            <DialogDescription>
              Route operational events to Cockpit Inbox, Local Dev Sink, Email (SMTP), Signed
              Webhooks, Slack, Teams, or PagerDuty.
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3 py-1">
            <ApiProblemBanner problem={ruleProblem} titlePrefix="Unable to Save Alert Rule" />
            {ruleValidationError ? (
              <p role="alert" className="rounded-md bg-destructive/10 px-3 py-2 text-xs text-destructive">
                {ruleValidationError}
              </p>
            ) : null}

            <div className="space-y-1">
              <Label htmlFor="rule-name">Rule Name</Label>
              <Input
                id="rule-name"
                value={ruleName}
                onChange={(e) => setRuleName(e.target.value)}
                placeholder="e.g. Feeder Storm PagerDuty Escalation"
              />
            </div>
            <div className="space-y-1">
              <Label htmlFor="rule-event-type">Event Type</Label>
              <Input
                id="rule-event-type"
                value={ruleEventType}
                onChange={(e) => setRuleEventType(e.target.value)}
                placeholder="energy.outage.escalated"
              />
            </div>
            <div className="grid grid-cols-2 gap-3">
              <div className="space-y-1">
                <Label htmlFor={ruleChannelSelectId}>Channel</Label>
                <Select
                  value={ruleChannel}
                  onValueChange={(v) => {
                    const parsed = parseChannel(v);
                    if (parsed) {
                      setRuleChannel(parsed);
                      if (
                        parsed === NotificationChannel.IN_APP ||
                        parsed === NotificationChannel.LOCAL_SINK
                      ) {
                        setRuleSecretRef('');
                      }
                    }
                  }}
                >
                  <SelectTrigger id={ruleChannelSelectId} aria-label="Alert rule channel">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={NotificationChannel.IN_APP}>IN_APP (Inbox)</SelectItem>
                    <SelectItem value={NotificationChannel.LOCAL_SINK}>
                      LOCAL_SINK (Dev Log)
                    </SelectItem>
                    <SelectItem value={NotificationChannel.EMAIL}>EMAIL (SMTP)</SelectItem>
                    <SelectItem value={NotificationChannel.WEBHOOK}>
                      WEBHOOK (HMAC Signed)
                    </SelectItem>
                    <SelectItem value={NotificationChannel.SLACK}>SLACK (secret_ref)</SelectItem>
                    <SelectItem value={NotificationChannel.TEAMS}>TEAMS (secret_ref)</SelectItem>
                    <SelectItem value={NotificationChannel.PAGERDUTY}>
                      PAGERDUTY (secret_ref)
                    </SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="space-y-1">
                <Label htmlFor={ruleSeveritySelectId}>Min Severity</Label>
                <Select
                  value={ruleSeverity}
                  onValueChange={(v) => {
                    const parsed = parseSeverity(v);
                    if (parsed) setRuleSeverity(parsed);
                  }}
                >
                  <SelectTrigger id={ruleSeveritySelectId} aria-label="Alert rule minimum severity">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={NotificationSeverity.INFO}>INFO</SelectItem>
                    <SelectItem value={NotificationSeverity.WARNING}>WARNING</SelectItem>
                    <SelectItem value={NotificationSeverity.HIGH}>HIGH</SelectItem>
                    <SelectItem value={NotificationSeverity.CRITICAL}>CRITICAL</SelectItem>
                  </SelectContent>
                </Select>
              </div>
            </div>

            <div className="grid grid-cols-2 gap-3">
              <div className="space-y-1">
                <Label htmlFor="rule-audiences">Target Audiences (comma-separated)</Label>
                <Input
                  id="rule-audiences"
                  value={ruleAudiences}
                  onChange={(e) => setRuleAudiences(e.target.value)}
                  placeholder="*, role_ops_operator"
                />
              </div>
              <div className="space-y-1">
                <Label htmlFor="rule-cooldown">Storm Cooldown (seconds)</Label>
                <Input
                  id="rule-cooldown"
                  type="number"
                  min={0}
                  max={86400}
                  value={ruleCooldown}
                  onChange={(e) => setRuleCooldown(e.target.value)}
                />
              </div>
            </div>

            {ruleChannel === NotificationChannel.WEBHOOK ? (
              <div className="space-y-1">
                <Label htmlFor="rule-endpoint-url">Webhook HTTPS Endpoint URL</Label>
                <Input
                  id="rule-endpoint-url"
                  value={ruleEndpointUrl}
                  onChange={(e) => setRuleEndpointUrl(e.target.value)}
                  placeholder="https://hooks.utility.example/alerts"
                />
              </div>
            ) : null}

            {ruleChannel === NotificationChannel.EMAIL ? (
              <div className="space-y-3 rounded-lg border border-border bg-muted/20 p-3">
                <p className="text-xs font-medium text-foreground">SMTP Delivery Configuration</p>
                <div className="grid grid-cols-3 gap-2">
                  <div className="col-span-2 space-y-1">
                    <Label htmlFor="smtp-host">SMTP Host *</Label>
                    <Input
                      id="smtp-host"
                      value={smtpHost}
                      onChange={(e) => setSmtpHost(e.target.value)}
                      placeholder="smtp.example.internal"
                    />
                  </div>
                  <div className="space-y-1">
                    <Label htmlFor="smtp-port">Port *</Label>
                    <Input
                      id="smtp-port"
                      type="number"
                      min={1}
                      max={65535}
                      value={smtpPort}
                      onChange={(e) => setSmtpPort(e.target.value)}
                    />
                  </div>
                </div>
                <div className="space-y-1">
                  <Label htmlFor="smtp-to">Recipient Email Addresses (comma-separated) *</Label>
                  <Input
                    id="smtp-to"
                    value={smtpToAddresses}
                    onChange={(e) => setSmtpToAddresses(e.target.value)}
                    placeholder="oncall@utility.example, ops@utility.example"
                  />
                </div>
                <div className="grid grid-cols-2 gap-2">
                  <div className="space-y-1">
                    <Label htmlFor="smtp-from">From Address</Label>
                    <Input
                      id="smtp-from"
                      value={smtpFromAddress}
                      onChange={(e) => setSmtpFromAddress(e.target.value)}
                    />
                  </div>
                  <div className="space-y-1">
                    <Label htmlFor="smtp-username">SMTP Username (Optional)</Label>
                    <Input
                      id="smtp-username"
                      value={smtpUsername}
                      onChange={(e) => setSmtpUsername(e.target.value)}
                    />
                  </div>
                </div>
                <div className="flex items-center gap-2">
                  <Switch
                    id={smtpUseTlsId}
                    checked={smtpUseTls}
                    onCheckedChange={setSmtpUseTls}
                  />
                  <Label htmlFor={smtpUseTlsId} className="cursor-pointer text-xs font-normal">
                    Enforce STARTTLS encryption
                  </Label>
                </div>
              </div>
            ) : null}

            {ruleChannel === NotificationChannel.WEBHOOK ||
            ruleChannel === NotificationChannel.EMAIL ||
            SECRET_URL_CHANNELS.includes(ruleChannel) ? (
              <div className="space-y-1">
                <Label htmlFor="rule-secret-ref">
                  Secret Reference (secret_store key)
                  {ruleChannel === NotificationChannel.EMAIL ? ' (Optional SMTP Password)' : ' *'}
                </Label>
                <Input
                  id="rule-secret-ref"
                  value={ruleSecretRef}
                  onChange={(e) => setRuleSecretRef(e.target.value)}
                  placeholder="e.g. pagerduty_storm_routing_key"
                />
              </div>
            ) : null}

            <div className="flex flex-wrap items-center gap-6 pt-1">
              <div className="flex items-center gap-2">
                <Switch
                  id={ruleNonSuppressibleId}
                  checked={ruleNonSuppressible}
                  onCheckedChange={setRuleNonSuppressible}
                />
                <Label
                  htmlFor={ruleNonSuppressibleId}
                  className="cursor-pointer text-xs font-normal"
                >
                  Non-suppressible (cannot be muted by users)
                </Label>
              </div>
              <div className="flex items-center gap-2">
                <Switch
                  id={ruleEnabledId}
                  checked={ruleEnabled}
                  onCheckedChange={setRuleEnabled}
                />
                <Label htmlFor={ruleEnabledId} className="cursor-pointer text-xs font-normal">
                  Enabled
                </Label>
              </div>
            </div>
          </div>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={upsertRoute.isPending}
              onClick={() => setRuleModalOpen(false)}
            >
              Cancel
            </Button>
            <Button
              type="button"
              disabled={upsertRoute.isPending}
              onClick={() => void handleSaveRule()}
            >
              {upsertRoute.isPending ? 'Saving…' : 'Save Alert Rule'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
