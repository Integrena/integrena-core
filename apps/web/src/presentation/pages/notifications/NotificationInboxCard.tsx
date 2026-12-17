import {
  Badge,
  Button,
  Card,
  CardContent,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import { Check, ExternalLink } from 'lucide-react';
import React from 'react';
import {
  type NotificationInboxItem,
  NotificationSeverity,
  type NotificationSeverityValue,
} from '../../../domain';
import {
  type CockpitNavigateFn,
  mapOpsStatusTone,
  parseCockpitDeepLink,
  stripSeverityPrefix,
} from '../../shared';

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

export interface NotificationInboxCardProps {
  readonly item: NotificationInboxItem;
  readonly isMarkingRead: boolean;
  readonly isAcknowledging: boolean;
  readonly onMarkRead: (id: string) => void;
  readonly onAcknowledge: (id: string) => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function NotificationInboxCard({
  item,
  isMarkingRead,
  isAcknowledging,
  onMarkRead,
  onAcknowledge,
  onNavigate,
}: NotificationInboxCardProps): React.JSX.Element {
  const deepTarget = parseCockpitDeepLink(item.deepLinkPath);
  const cleanTitle = stripSeverityPrefix(item.title);

  return (
    <Card
      className={`overflow-hidden transition-colors ${severityBorderStripe(item.severity)} ${
        item.isRead ? 'bg-card opacity-85' : 'bg-accent/20 shadow-2xs'
      }`}
    >
      <CardContent className="flex flex-col gap-3 p-4 sm:flex-row sm:items-start sm:justify-between">
        <div className="min-w-0 flex-1 space-y-1.5">
          <div className="flex flex-wrap items-center gap-2">
            <StatusBadge label={item.severity} tone={mapOpsStatusTone(item.severity)} />
            <Badge variant="outline" className="text-xs">
              {item.category}
            </Badge>
            <span className="font-mono text-xs text-muted-foreground">{item.eventType}</span>
            {item.suppressedCount > 0 ? (
              <Badge variant="secondary" className="text-xs">
                +{item.suppressedCount} coalesced during cooldown
              </Badge>
            ) : null}
          </div>

          <p className="text-sm font-semibold leading-snug text-foreground">{cleanTitle}</p>
          <p className="text-sm leading-relaxed text-muted-foreground">{item.body}</p>
          <p title={formatUtcTimestamp(item.createdAt)} className="text-xs text-muted-foreground">
            <span className="font-mono tabular-nums text-foreground">
              {formatLocalTimestamp(item.createdAt)}
            </span>{' '}
            ({formatRelativeTime(item.createdAt)}) · Source:{' '}
            <span className="font-mono">{item.sourceService}</span>
            {item.acknowledgedAt ? ` · Acknowledged ${formatLocalTimestamp(item.acknowledgedAt)}` : ''}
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
              disabled={isMarkingRead}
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
              disabled={isAcknowledging}
              onClick={() => onAcknowledge(item.id)}
            >
              Acknowledge
            </Button>
          ) : null}
        </div>
      </CardContent>
    </Card>
  );
}
