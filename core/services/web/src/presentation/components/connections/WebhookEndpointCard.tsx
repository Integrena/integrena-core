import {
  Badge,
  Button,
  CopyableIdPill,
  DataTable,
  FormSection,
  formatLocalTimestamp,
  StatusBadge,
  StatusTone,
  Switch,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { KeyRound, Plus, Trash2, Webhook } from 'lucide-react';
import React from 'react';
import {
  type WebhookEndpoint,
  type WebhookEventRoute,
  WebhookVerificationStrategy,
} from '../../../domain';

export function resolveFullIngressUrl(ingressPath: string): string {
  if (typeof window !== 'undefined' && window.location?.origin) {
    return `${window.location.origin}${ingressPath}`;
  }
  return ingressPath;
}

export interface WebhookEndpointCardProps {
  readonly endpoint: WebhookEndpoint;
  readonly routeColumns: ColumnDef<WebhookEventRoute>[];
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly isUpdating: boolean;
  readonly onToggleActive: (endpoint: WebhookEndpoint, isActive: boolean) => void;
  readonly onRotateSecret: (endpoint: WebhookEndpoint) => void;
  readonly onAddRoute: (endpoint: WebhookEndpoint) => void;
  readonly onDeleteEndpoint: (endpoint: WebhookEndpoint) => void;
}

export function WebhookEndpointCard({
  endpoint: ep,
  routeColumns,
  canOperate,
  canAdmin,
  isUpdating,
  onToggleActive,
  onRotateSecret,
  onAddRoute,
  onDeleteEndpoint,
}: WebhookEndpointCardProps): React.JSX.Element {
  return (
    <FormSection
      title={ep.name}
      description={
        ep.description || 'Universal inbound webhook endpoint routing DATA and COMMAND payloads.'
      }
      actions={
        <div className="flex flex-wrap items-center gap-2">
          <div className="flex items-center gap-1.5 pr-1">
            {canOperate ? (
              <Switch
                aria-label={`Toggle ${ep.name} active`}
                checked={ep.isActive}
                disabled={isUpdating}
                onCheckedChange={(checked) => onToggleActive(ep, checked)}
              />
            ) : null}
            <StatusBadge
              tone={ep.isActive ? StatusTone.HEALTHY : StatusTone.NEUTRAL}
              label={ep.isActive ? 'Active' : 'Paused'}
            />
          </div>
          {canOperate && ep.verificationStrategy !== WebhookVerificationStrategy.MUTUAL_TLS ? (
            <Button
              type="button"
              size="sm"
              variant="outline"
              className="gap-1.5"
              onClick={() => onRotateSecret(ep)}
            >
              <KeyRound aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Rotate Secret</span>
            </Button>
          ) : null}
          {canOperate ? (
            <Button type="button" size="sm" className="gap-1.5" onClick={() => onAddRoute(ep)}>
              <Plus aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Add Event Route</span>
            </Button>
          ) : null}
          {canAdmin ? (
            <Button
              type="button"
              size="sm"
              variant="ghost"
              className="text-destructive hover:text-destructive"
              aria-label={`Delete endpoint ${ep.name}`}
              onClick={() => onDeleteEndpoint(ep)}
            >
              <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          ) : null}
        </div>
      }
    >
      <div className="space-y-4">
        <div className="flex flex-wrap items-center gap-3 rounded-md border border-border bg-muted/30 px-3.5 py-2.5 text-xs">
          <span className="font-medium text-muted-foreground">Ingress URL</span>
          <CopyableIdPill value={resolveFullIngressUrl(ep.ingressPath)} truncateLength={64} />
          <Badge variant="outline">{ep.verificationStrategy}</Badge>
          {ep.primarySecretRef ? (
            <span className="text-muted-foreground">
              Secret Ref: <code className="font-mono text-foreground">{ep.primarySecretRef}</code>
            </span>
          ) : null}
          {ep.allowedMtlsSubject ? (
            <span className="text-muted-foreground">
              mTLS Subject:{' '}
              <code className="font-mono text-foreground">{ep.allowedMtlsSubject}</code>
            </span>
          ) : null}
          {ep.secretRotatedAtUtc ? (
            <span className="text-muted-foreground">
              Rotated: {formatLocalTimestamp(ep.secretRotatedAtUtc)}
            </span>
          ) : null}
        </div>

        <DataTable
          variant="grid"
          columns={routeColumns}
          data={ep.eventRoutes}
          getRowId={(r) => r.id}
          ariaLabel={`Event routes for ${ep.name}`}
          emptyIcon={<Webhook aria-hidden="true" className="h-6 w-6" />}
          emptyTitle="No event routes configured"
        />
      </div>
    </FormSection>
  );
}
