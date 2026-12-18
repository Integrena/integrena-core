import { Button, ConfirmActionDialog, FormSection, Skeleton } from '@integrena/ui';
import { Plus, Webhook } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useCreateWebhookEndpoint,
  useCreateWebhookEventRoute,
  useDeleteWebhookEndpoint,
  useDeleteWebhookEventRoute,
  useRotateWebhookSecret,
  useUpdateWebhookEndpoint,
  useWebhookEndpoints,
} from '../../../application';
import type { ConnectionEntityConfig, WebhookEndpoint, WebhookEventRoute } from '../../../domain';
import { ApiProblemBanner } from '../../shared';
import { AddWebhookRouteDialog } from './AddWebhookRouteDialog';
import { CreateWebhookEndpointDialog } from './CreateWebhookEndpointDialog';
import { RotateWebhookSecretDialog } from './RotateWebhookSecretDialog';
import { buildWebhookRouteColumns } from './webhook-route-columns';
import { resolveFullIngressUrl, WebhookEndpointCard } from './WebhookEndpointCard';

async function runOkMutation<T>(fn: () => Promise<{ readonly ok: boolean } & T>): Promise<boolean> {
  try {
    return (await fn()).ok;
  } catch {
    return false;
  }
}

export interface ConnectionInboundRoutesTabProps {
  readonly connectionId: string;
  readonly connectionSlug: string;
  readonly connectionName: string;
  readonly entities: readonly ConnectionEntityConfig[];
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
}

export function ConnectionInboundRoutesTab({
  connectionId,
  connectionSlug,
  connectionName,
  entities,
  canOperate,
  canAdmin,
}: ConnectionInboundRoutesTabProps): React.JSX.Element {
  const endpointsQuery = useWebhookEndpoints(connectionId);
  const createEndpoint = useCreateWebhookEndpoint();
  const updateEndpoint = useUpdateWebhookEndpoint();
  const deleteEndpoint = useDeleteWebhookEndpoint();
  const rotateSecret = useRotateWebhookSecret();
  const createRoute = useCreateWebhookEventRoute();
  const deleteRoute = useDeleteWebhookEventRoute();

  const [createEndpointOpen, setCreateEndpointOpen] = useState(false);
  const [rotateTarget, setRotateTarget] = useState<WebhookEndpoint | null>(null);
  const [addRouteTarget, setAddRouteTarget] = useState<WebhookEndpoint | null>(null);
  const [deleteEndpointTarget, setDeleteEndpointTarget] = useState<WebhookEndpoint | null>(null);
  const [deleteRouteTarget, setDeleteRouteTarget] = useState<WebhookEventRoute | null>(null);

  const endpoints = endpointsQuery.data ?? [];

  const routeColumns = useMemo(
    () =>
      buildWebhookRouteColumns({
        canOperate,
        isDeletePending: deleteRoute.isPending,
        onDeleteRoute: (route) => {
          deleteRoute.reset();
          setDeleteRouteTarget(route);
        },
      }),
    [canOperate, deleteRoute],
  );

  return (
    <div className="space-y-6">
      <ApiProblemBanner
        problem={endpointsQuery.problem}
        onRetry={() => void endpointsQuery.refetch()}
      />

      {endpointsQuery.isLoading ? (
        <Skeleton className="h-44 w-full" />
      ) : endpoints.length === 0 ? (
        <FormSection
          title="Inbound Webhook Ingress"
          description="No inbound webhook endpoint is bound to this connection yet. Bind one to multiplex DATA sync pushes and COMMAND workflows over a single clean URL."
          actions={
            canOperate ? (
              <Button
                type="button"
                size="sm"
                className="gap-1.5"
                onClick={() => setCreateEndpointOpen(true)}
              >
                <Plus aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Create Inbound Endpoint</span>
              </Button>
            ) : null
          }
        >
          <div className="flex items-center gap-3 rounded-md border border-dashed border-border p-4 text-sm text-muted-foreground">
            <Webhook aria-hidden="true" className="h-5 w-5 shrink-0" />
            <span>
              External systems push signed JSON payloads to{' '}
              <code className="font-mono text-xs text-foreground">
                {resolveFullIngressUrl(`/api/v1/ingress/${connectionSlug}`)}
              </code>
              .
            </span>
          </div>
        </FormSection>
      ) : (
        endpoints.map((ep) => (
          <WebhookEndpointCard
            key={ep.id}
            endpoint={ep}
            routeColumns={routeColumns}
            canOperate={canOperate}
            canAdmin={canAdmin}
            isUpdating={updateEndpoint.isPending}
            onToggleActive={(target, isActive) =>
              updateEndpoint.mutate({ endpointId: target.id, command: { isActive } })
            }
            onRotateSecret={setRotateTarget}
            onAddRoute={setAddRouteTarget}
            onDeleteEndpoint={(target) => {
              deleteEndpoint.reset();
              setDeleteEndpointTarget(target);
            }}
          />
        ))
      )}

      <CreateWebhookEndpointDialog
        open={createEndpointOpen}
        onOpenChange={setCreateEndpointOpen}
        connectionId={connectionId}
        defaultSlug={connectionSlug}
        defaultName={`${connectionName} Inbound`}
        isPending={createEndpoint.isPending}
        onSubmit={(cmd) => runOkMutation(() => createEndpoint.mutateAsync(cmd))}
      />

      <RotateWebhookSecretDialog
        open={rotateTarget !== null}
        onOpenChange={(open) => { if (!open) setRotateTarget(null); }}
        endpointName={rotateTarget?.name ?? ''}
        isPending={rotateSecret.isPending}
        onSubmit={(cmd) =>
          rotateTarget
            ? runOkMutation(() =>
                rotateSecret.mutateAsync({ endpointId: rotateTarget.id, command: cmd }),
              )
            : Promise.resolve(false)
        }
      />

      <AddWebhookRouteDialog
        open={addRouteTarget !== null}
        onOpenChange={(open) => { if (!open) setAddRouteTarget(null); }}
        endpointName={addRouteTarget?.name ?? ''}
        entities={entities}
        isPending={createRoute.isPending}
        onSubmit={(cmd) =>
          addRouteTarget
            ? runOkMutation(() =>
                createRoute.mutateAsync({ endpointId: addRouteTarget.id, command: cmd }),
              )
            : Promise.resolve(false)
        }
      />

      <ConfirmActionDialog
        open={deleteEndpointTarget !== null}
        onOpenChange={(open) => {
          if (!open) {
            setDeleteEndpointTarget(null);
            deleteEndpoint.reset();
          }
        }}
        title="Delete Inbound Webhook Endpoint"
        description={
          <>
            Delete endpoint{' '}
            <span className="font-semibold text-foreground">{deleteEndpointTarget?.name}</span> and
            all of its event routes? Incoming webhooks to this URL will be rejected.
          </>
        }
        confirmLabel="Delete Endpoint"
        pendingLabel="Deleting..."
        isPending={deleteEndpoint.isPending}
        errorMessage={
          deleteEndpoint.data && !deleteEndpoint.data.ok ? deleteEndpoint.data.error.message : null
        }
        onConfirm={() => {
          if (!deleteEndpointTarget) return;
          deleteEndpoint.mutate(deleteEndpointTarget.id, {
            onSuccess: (res) => {
              if (res.ok) setDeleteEndpointTarget(null);
            },
          });
        }}
      />

      <ConfirmActionDialog
        open={deleteRouteTarget !== null}
        onOpenChange={(open) => {
          if (!open) {
            setDeleteRouteTarget(null);
            deleteRoute.reset();
          }
        }}
        title="Remove Event Route"
        description={
          <>
            Remove route{' '}
            <span className="font-mono font-semibold text-foreground">
              {deleteRouteTarget?.eventPattern}
            </span>
            ? Future matching webhooks will be rejected as unmapped.
          </>
        }
        confirmLabel="Remove Route"
        pendingLabel="Removing..."
        isPending={deleteRoute.isPending}
        errorMessage={
          deleteRoute.data && !deleteRoute.data.ok ? deleteRoute.data.error.message : null
        }
        onConfirm={() => {
          if (!deleteRouteTarget) return;
          deleteRoute.mutate(
            { endpointId: deleteRouteTarget.endpointId, routeId: deleteRouteTarget.id },
            {
              onSuccess: (res) => {
                if (res.ok) setDeleteRouteTarget(null);
              },
            },
          );
        }}
      />
    </div>
  );
}
