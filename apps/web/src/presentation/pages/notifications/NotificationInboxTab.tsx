import {
  type ApiProblem,
  Badge,
  Button,
  Card,
  CardContent,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
  StatusBadge,
  Switch,
} from '@integrena/ui';
import {
  Bell,
  Check,
  CheckCheck,
  ChevronLeft,
  ChevronRight,
  ExternalLink,
  Search,
  X,
} from 'lucide-react';
import React, { useId } from 'react';
import {
  AlertCategory,
  type NotificationInboxItem,
  NotificationSeverity,
  type NotificationSeverityValue,
} from '../../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  parseCockpitDeepLink,
  stripSeverityPrefix,
} from '../../shared';

const ALL_VALUE = '__ALL__';

function severityBorderStripe(severity: NotificationSeverityValue): string {
  switch (severity) {
    case NotificationSeverity.CRITICAL:
      return 'border-l-4 border-l-destructive';
    case NotificationSeverity.HIGH:
    case NotificationSeverity.WARNING:
      return 'border-l-4 border-l-warning';
    default:
      return 'border-l-4 border-l-primary';
  }
}

export interface NotificationInboxTabProps {
  readonly items: readonly NotificationInboxItem[];
  readonly total: number;
  readonly unreadCount: number;
  readonly pageSize: number;
  readonly offset: number;
  readonly isLoading: boolean;
  readonly isFetching: boolean;
  readonly problem: ApiProblem | null;
  readonly severityFilter: string;
  readonly categoryFilter: string;
  readonly unreadOnly: boolean;
  readonly search: string;
  readonly onSeverityChange: (v: string) => void;
  readonly onCategoryChange: (v: string) => void;
  readonly onUnreadOnlyChange: (v: boolean) => void;
  readonly onSearchChange: (v: string) => void;
  readonly onOffsetChange: (nextOffset: number) => void;
  readonly onRetry: () => void;
  readonly onMarkRead: (id: string) => void;
  readonly onMarkAllRead: () => void;
  readonly onAcknowledge: (id: string) => void;
  readonly markingId?: string;
  readonly acknowledgingId?: string;
  readonly isMarkingAllRead: boolean;
  readonly onNavigate: CockpitNavigateFn;
}

export function NotificationInboxTab({
  items,
  total,
  unreadCount,
  pageSize,
  offset,
  isLoading,
  isFetching,
  problem,
  severityFilter,
  categoryFilter,
  unreadOnly,
  search,
  onSeverityChange,
  onCategoryChange,
  onUnreadOnlyChange,
  onSearchChange,
  onOffsetChange,
  onRetry,
  onMarkRead,
  onMarkAllRead,
  onAcknowledge,
  markingId,
  acknowledgingId,
  isMarkingAllRead,
  onNavigate,
}: NotificationInboxTabProps): React.JSX.Element {
  const unreadOnlySwitchId = useId();
  const hasFilters =
    severityFilter !== ALL_VALUE ||
    categoryFilter !== ALL_VALUE ||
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
              onChange={(e) => onSearchChange(e.target.value)}
              placeholder="Search alerts, event, correlation…"
              aria-label="Search inbox alerts"
              className="h-9 pl-8 pr-8 text-xs"
            />
            {search ? (
              <button
                type="button"
                aria-label="Clear inbox search"
                onClick={() => onSearchChange('')}
                className="absolute right-2.5 top-1/2 -translate-y-1/2 text-muted-foreground hover:text-foreground"
              >
                <X aria-hidden="true" className="h-3.5 w-3.5" />
              </button>
            ) : null}
          </div>

          <Select value={severityFilter} onValueChange={onSeverityChange}>
            <SelectTrigger className="h-9 w-36 text-xs" aria-label="Filter inbox by severity">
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

          <Select value={categoryFilter} onValueChange={onCategoryChange}>
            <SelectTrigger className="h-9 w-36 text-xs" aria-label="Filter inbox by category">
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

          <div className="flex items-center gap-2 pl-1 text-xs text-muted-foreground">
            <Switch
              id={unreadOnlySwitchId}
              checked={unreadOnly}
              onCheckedChange={onUnreadOnlyChange}
            />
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
                onSeverityChange(ALL_VALUE);
                onCategoryChange(ALL_VALUE);
                onUnreadOnlyChange(false);
                onSearchChange('');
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
            disabled={isMarkingAllRead}
            onClick={onMarkAllRead}
          >
            <CheckCheck aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Mark all read</span>
          </Button>
        ) : null}
      </div>

      <ApiProblemBanner problem={problem} titlePrefix="Unable to Load Inbox" onRetry={onRetry} />

      <div className="space-y-2.5">
        {isLoading ? (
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
          items.map((item) => {
            const deepTarget = parseCockpitDeepLink(item.deepLinkPath);
            const cleanTitle = stripSeverityPrefix(item.title);
            return (
              <Card
                key={item.id}
                className={`overflow-hidden transition-colors ${severityBorderStripe(item.severity)} ${
                  item.isRead ? 'bg-card opacity-85' : 'bg-accent/20 shadow-2xs'
                }`}
              >
                <CardContent className="flex flex-col gap-3 p-4 sm:flex-row sm:items-start sm:justify-between">
                  <div className="min-w-0 flex-1 space-y-1.5">
                    <div className="flex flex-wrap items-center gap-2">
                      <StatusBadge
                        label={item.severity}
                        tone={mapOpsStatusTone(item.severity)}
                      />
                      <Badge variant="outline" className="text-xs">
                        {item.category}
                      </Badge>
                      <span className="font-mono text-xs text-muted-foreground">
                        {item.eventType}
                      </span>
                      {item.suppressedCount > 0 ? (
                        <Badge variant="secondary" className="text-xs">
                          +{item.suppressedCount} coalesced during cooldown
                        </Badge>
                      ) : null}
                    </div>

                    <p className="text-sm font-semibold leading-snug text-foreground">
                      {cleanTitle}
                    </p>
                    <p className="text-sm leading-relaxed text-muted-foreground">{item.body}</p>
                    <p
                      title={formatUtcTimestamp(item.createdAt)}
                      className="text-xs text-muted-foreground"
                    >
                      <span className="font-mono tabular-nums text-foreground">
                        {formatLocalTimestamp(item.createdAt)}
                      </span>{' '}
                      ({formatRelativeTime(item.createdAt)}) · Source:{' '}
                      <span className="font-mono">{item.sourceService}</span>
                      {item.acknowledgedAt
                        ? ` · Acknowledged ${formatLocalTimestamp(item.acknowledgedAt)}`
                        : ''}
                    </p>
                  </div>

                  <div className="flex shrink-0 flex-wrap items-center gap-1.5">
                    {deepTarget ? (
                      <Button
                        type="button"
                        variant="outline"
                        size="xs"
                        className="gap-1"
                        onClick={() => onNavigate(deepTarget)}
                      >
                        <ExternalLink aria-hidden="true" className="h-3 w-3" />
                        <span>Inspect</span>
                      </Button>
                    ) : null}
                    {!item.isRead ? (
                      <Button
                        type="button"
                        variant="ghost"
                        size="xs"
                        className="gap-1"
                        disabled={markingId === item.id}
                        onClick={() => onMarkRead(item.id)}
                      >
                        <Check aria-hidden="true" className="h-3 w-3" />
                        <span>Read</span>
                      </Button>
                    ) : null}
                    {!item.acknowledgedAt ? (
                      <Button
                        type="button"
                        variant="secondary"
                        size="xs"
                        disabled={acknowledgingId === item.id}
                        onClick={() => onAcknowledge(item.id)}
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

      {total > pageSize ? (
        <div className="flex items-center justify-between text-xs text-muted-foreground">
          <span>
            Showing {offset + 1}–{Math.min(offset + pageSize, total)} of {total}
          </span>
          <div className="flex items-center gap-2">
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="h-8 gap-1 text-xs"
              disabled={offset === 0 || isFetching}
              onClick={() => onOffsetChange(Math.max(0, offset - pageSize))}
            >
              <ChevronLeft aria-hidden="true" className="h-3.5 w-3.5" />
              Previous
            </Button>
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="h-8 gap-1 text-xs"
              disabled={offset + pageSize >= total || isFetching}
              onClick={() => onOffsetChange(offset + pageSize)}
            >
              Next
              <ChevronRight aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          </div>
        </div>
      ) : null}
    </div>
  );
}
