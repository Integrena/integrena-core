import {
  Button,
  Card,
  CardContent,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
  Switch,
} from '@integrena/ui';
import { Bell, CheckCheck, Search, X } from 'lucide-react';
import React, { useId, useState } from 'react';
import {
  useAcknowledgeNotification,
  useDebouncedValue,
  useMarkAllNotificationsRead,
  useMarkNotificationRead,
  useNotificationInbox,
  useOperatorSession,
} from '../../../application';
import { AlertCategory, NotificationSeverity } from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, OffsetPaginationBar } from '../../shared';
import {
  ALL_NOTIFICATION_FILTER,
  CATEGORY_VALUES,
  SEVERITY_VALUES,
} from './notification-constants';
import { NotificationInboxCard } from './NotificationInboxCard';

const PAGE_SIZE = 25;

export interface NotificationInboxTabProps {
  readonly onNavigate: CockpitNavigateFn;
}

export function NotificationInboxTab({
  onNavigate,
}: NotificationInboxTabProps): React.JSX.Element {
  const { orgUnitId, subject } = useOperatorSession();
  const unreadOnlySwitchId = useId();

  const [severityFilter, setSeverityFilter] = useState<string>(ALL_NOTIFICATION_FILTER);
  const [categoryFilter, setCategoryFilter] = useState<string>(ALL_NOTIFICATION_FILTER);
  const [unreadOnly, setUnreadOnly] = useState<boolean>(false);
  const [search, setSearch] = useState<string>('');
  const debouncedSearch = useDebouncedValue(search.trim(), 300);

  const scopeKey = `${orgUnitId}::${subject}::${severityFilter}::${categoryFilter}::${String(unreadOnly)}::${debouncedSearch}`;
  const [pagination, setPagination] = useState<{
    readonly scopeKey: string;
    readonly offset: number;
  }>({ scopeKey, offset: 0 });
  const offset = pagination.scopeKey === scopeKey ? pagination.offset : 0;

  const inboxQuery = useNotificationInbox({
    severity:
      severityFilter === ALL_NOTIFICATION_FILTER
        ? undefined
        : SEVERITY_VALUES.find((v) => v === severityFilter),
    category:
      categoryFilter === ALL_NOTIFICATION_FILTER
        ? undefined
        : CATEGORY_VALUES.find((v) => v === categoryFilter),
    unreadOnly,
    search: debouncedSearch || undefined,
    limit: PAGE_SIZE,
    offset,
  });

  const markRead = useMarkNotificationRead();
  const markAllRead = useMarkAllNotificationsRead();
  const acknowledge = useAcknowledgeNotification();

  const items = inboxQuery.data?.items ?? [];
  const total = inboxQuery.data?.total ?? 0;
  const unreadCount = inboxQuery.data?.unreadCount ?? 0;

  const hasFilters =
    severityFilter !== ALL_NOTIFICATION_FILTER ||
    categoryFilter !== ALL_NOTIFICATION_FILTER ||
    unreadOnly ||
    search.trim().length > 0;

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-2.5">
          <div className="relative w-64">
            <Search
              aria-hidden="true"
              className="pointer-events-none absolute left-3 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground"
            />
            <Input
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Search alerts, event, correlation…"
              aria-label="Search inbox alerts"
              className="h-9 pl-8 pr-8 text-xs"
            />
            {search ? (
              <button
                type="button"
                aria-label="Clear inbox search"
                onClick={() => setSearch('')}
                className="absolute right-2.5 top-1/2 -translate-y-1/2 text-muted-foreground hover:text-foreground"
              >
                <X aria-hidden="true" className="h-3.5 w-3.5" />
              </button>
            ) : null}
          </div>

          <Select value={severityFilter} onValueChange={setSeverityFilter}>
            <SelectTrigger className="h-9 w-36 text-xs" aria-label="Filter inbox by severity">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL_NOTIFICATION_FILTER}>All Severities</SelectItem>
              <SelectItem value={NotificationSeverity.CRITICAL}>Critical</SelectItem>
              <SelectItem value={NotificationSeverity.HIGH}>High</SelectItem>
              <SelectItem value={NotificationSeverity.WARNING}>Warning</SelectItem>
              <SelectItem value={NotificationSeverity.INFO}>Info</SelectItem>
            </SelectContent>
          </Select>

          <Select value={categoryFilter} onValueChange={setCategoryFilter}>
            <SelectTrigger className="h-9 w-36 text-xs" aria-label="Filter inbox by category">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL_NOTIFICATION_FILTER}>All Categories</SelectItem>
              <SelectItem value={AlertCategory.OUTAGE}>Outage</SelectItem>
              <SelectItem value={AlertCategory.DATA_QUALITY}>Data Quality</SelectItem>
              <SelectItem value={AlertCategory.SYNC}>Sync</SelectItem>
              <SelectItem value={AlertCategory.REPLAY}>Replay</SelectItem>
              <SelectItem value={AlertCategory.SECURITY}>Security</SelectItem>
              <SelectItem value={AlertCategory.SYSTEM}>System</SelectItem>
            </SelectContent>
          </Select>

          <div className="flex items-center gap-2 pl-1 text-xs text-muted-foreground">
            <Switch id={unreadOnlySwitchId} checked={unreadOnly} onCheckedChange={setUnreadOnly} />
            <Label htmlFor={unreadOnlySwitchId} className="cursor-pointer text-xs font-normal">
              Unread only
            </Label>
          </div>

          {hasFilters ? (
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="h-8 text-xs text-muted-foreground"
              onClick={() => {
                setSeverityFilter(ALL_NOTIFICATION_FILTER);
                setCategoryFilter(ALL_NOTIFICATION_FILTER);
                setUnreadOnly(false);
                setSearch('');
              }}
            >
              Clear filters
            </Button>
          ) : null}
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
            <span>Mark all read</span>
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
          <div className="space-y-2.5">
            <Skeleton className="h-24 w-full rounded-lg" />
            <Skeleton className="h-24 w-full rounded-lg" />
          </div>
        ) : items.length === 0 ? (
          <Card className="rounded-lg border-dashed">
            <CardContent className="flex flex-col items-center gap-2 py-12 text-center">
              <Bell aria-hidden="true" className="h-6 w-6 text-muted-foreground" />
              <p className="text-sm font-medium text-foreground">
                No operational alerts match your current filter.
              </p>
              <p className="text-xs text-muted-foreground">
                Alerts from outage escalations, quarantine spikes, and sync failures appear here.
              </p>
            </CardContent>
          </Card>
        ) : (
          items.map((item) => (
            <NotificationInboxCard
              key={item.id}
              item={item}
              isMarkingRead={markRead.isPending && markRead.variables === item.id}
              isAcknowledging={acknowledge.isPending && acknowledge.variables === item.id}
              onMarkRead={(id) => markRead.mutate(id)}
              onAcknowledge={(id) => acknowledge.mutate(id)}
              onNavigate={onNavigate}
            />
          ))
        )}
      </div>

      {total > PAGE_SIZE ? (
        <OffsetPaginationBar
          offset={offset}
          pageSize={PAGE_SIZE}
          itemCount={items.length}
          totalCount={total}
          isFetching={inboxQuery.isFetching}
          onPrevious={() => setPagination({ scopeKey, offset: Math.max(0, offset - PAGE_SIZE) })}
          onNext={() => setPagination({ scopeKey, offset: offset + PAGE_SIZE })}
        />
      ) : null}
    </div>
  );
}
