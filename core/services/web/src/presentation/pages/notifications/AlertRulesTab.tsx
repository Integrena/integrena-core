import { type ApiProblem, Button, ConfirmActionDialog, DataTable } from '@integrena/ui';
import { Plus, ShieldAlert } from 'lucide-react';
import React, { useCallback, useMemo, useState } from 'react';
import {
  useDeleteNotificationRoute,
  useNotificationRoutes,
  useUpsertNotificationRoute,
} from '../../../application';
import type { NotificationRouteItem } from '../../../domain';
import { ApiProblemBanner } from '../../shared';
import { buildAlertRuleColumns } from './alert-rule-columns';
import { AlertRuleSheet } from './AlertRuleSheet';

export interface AlertRulesTabProps {
  readonly canAdmin: boolean;
}

export function AlertRulesTab({ canAdmin }: AlertRulesTabProps): React.JSX.Element {
  const routesQuery = useNotificationRoutes();
  const { mutate: mutateUpsert, isPending: isUpsertPending } = useUpsertNotificationRoute();
  const { mutateAsync: mutateDeleteAsync, isPending: isDeletePending } =
    useDeleteNotificationRoute();

  const [deleteTarget, setDeleteTarget] = useState<NotificationRouteItem | null>(null);
  const [deleteProblem, setDeleteProblem] = useState<ApiProblem | null>(null);
  const [ruleSheetOpen, setRuleSheetOpen] = useState<boolean>(false);
  const [editingRoute, setEditingRoute] = useState<NotificationRouteItem | null>(null);

  const handleToggleRouteEnabled = useCallback(
    (route: NotificationRouteItem, nextEnabled: boolean) => {
      mutateUpsert({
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
    [mutateUpsert],
  );

  const handleEditRoute = useCallback((route: NotificationRouteItem) => {
    setEditingRoute(route);
    setRuleSheetOpen(true);
  }, []);

  const handleRequestDelete = useCallback((route: NotificationRouteItem) => {
    setDeleteProblem(null);
    setDeleteTarget(route);
  }, []);

  const handleConfirmDeleteRoute = async (): Promise<void> => {
    if (!deleteTarget) return;
    setDeleteProblem(null);
    try {
      const res = await mutateDeleteAsync(deleteTarget.id);
      if (res.ok) setDeleteTarget(null);
      else setDeleteProblem(res.error);
    } catch (error) {
      setDeleteProblem({
        code: 'NETWORK_FAILURE',
        status: 0,
        message: error instanceof Error ? error.message : 'Unable to delete alert rule.',
      });
    }
  };

  const columns = useMemo(
    () =>
      buildAlertRuleColumns({
        canAdmin,
        isUpsertPending,
        onToggleEnabled: handleToggleRouteEnabled,
        onEdit: handleEditRoute,
        onRequestDelete: handleRequestDelete,
      }),
    [canAdmin, handleEditRoute, handleRequestDelete, handleToggleRouteEnabled, isUpsertPending],
  );

  const routes = routesQuery.data ?? [];

  return (
    <div className="space-y-4">
      <ApiProblemBanner
        problem={routesQuery.problem}
        titlePrefix="Unable to Load Alert Rules"
        onRetry={() => void routesQuery.refetch()}
      />

      <DataTable
        variant="grid"
        columns={columns}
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
        isPending={isDeletePending}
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

      <AlertRuleSheet
        open={ruleSheetOpen}
        editingRoute={editingRoute}
        onOpenChange={setRuleSheetOpen}
      />
    </div>
  );
}
