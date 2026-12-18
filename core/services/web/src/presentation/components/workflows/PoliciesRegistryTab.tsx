import { Button, DataTable, FormSection, Skeleton } from '@integrena/ui';
import { Plus, ShieldCheck } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useCalendarEvents,
  useCreateCalendarEvent,
  useCreatePolicy,
  useDeleteCalendarEvent,
  useDeletePolicy,
  usePolicies,
  usePolicyTypes,
  useUpdatePolicy,
} from '../../../application';
import type {
  CreateCalendarEventCommand,
  CreatePolicyCommand,
  PolicyRecord,
  UpdatePolicyCommand,
} from '../../../domain';
import { ApiProblemBanner, AuditedActionDialog } from '../../shared';
import { buildPolicyColumns } from './policy-columns';
import { PolicyEditorPanel } from './PolicyEditorPanel';
import { UtilityCalendarSection } from './UtilityCalendarSection';

export interface PoliciesRegistryTabProps {
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
}

export function PoliciesRegistryTab({
  canOperate,
  canAdmin,
}: PoliciesRegistryTabProps): React.JSX.Element {
  const policyTypesQuery = usePolicyTypes();
  const policiesQuery = usePolicies();
  const calendarQuery = useCalendarEvents({ activeOnly: true });

  const createPolicy = useCreatePolicy();
  const updatePolicy = useUpdatePolicy();
  const deletePolicy = useDeletePolicy();
  const createEvent = useCreateCalendarEvent();
  const deleteEvent = useDeleteCalendarEvent();

  const [editorMode, setEditorMode] = useState<
    { readonly open: false } | { readonly open: true; readonly policy: PolicyRecord | null }
  >({ open: false });
  const [deleteTarget, setDeleteTarget] = useState<PolicyRecord | null>(null);

  const policyTypes = policyTypesQuery.data ?? [];
  const policies = policiesQuery.data ?? [];

  const typeLabelMap = useMemo(() => {
    const map = new Map<string, string>();
    for (const desc of policyTypes) {
      map.set(desc.policyType, desc.displayName);
    }
    return map;
  }, [policyTypes]);

  const openEditor = (policy: PolicyRecord | null): void => {
    createPolicy.reset();
    updatePolicy.reset();
    setEditorMode({ open: true, policy });
  };

  const closeEditor = (): void => {
    createPolicy.reset();
    updatePolicy.reset();
    setEditorMode({ open: false });
  };

  const columns = useMemo(
    () =>
      buildPolicyColumns({
        typeLabelMap,
        canOperate,
        canAdmin,
        isDeletePending: deletePolicy.isPending,
        onEdit: (policy) => {
          createPolicy.reset();
          updatePolicy.reset();
          setEditorMode({ open: true, policy });
        },
        onDelete: (policy) => {
          deletePolicy.reset();
          setDeleteTarget(policy);
        },
      }),
    [canAdmin, canOperate, createPolicy, deletePolicy, typeLabelMap, updatePolicy],
  );

  if (editorMode.open) {
    const saveProblem =
      editorMode.policy !== null
        ? updatePolicy.data && !updatePolicy.data.ok
          ? updatePolicy.data.error
          : null
        : createPolicy.data && !createPolicy.data.ok
          ? createPolicy.data.error
          : null;
    return (
      <PolicyEditorPanel
        key={editorMode.policy?.id ?? 'new'}
        policyTypes={policyTypes}
        existingPolicy={editorMode.policy}
        canOperate={canOperate}
        isSaving={createPolicy.isPending || updatePolicy.isPending}
        problem={saveProblem}
        onCancel={closeEditor}
        onCreate={async (cmd: CreatePolicyCommand) => {
          try {
            return (await createPolicy.mutateAsync(cmd)).ok;
          } catch {
            return false;
          }
        }}
        onUpdate={async (cmd: UpdatePolicyCommand) => {
          try {
            return (await updatePolicy.mutateAsync(cmd)).ok;
          } catch {
            return false;
          }
        }}
      />
    );
  }

  return (
    <div className="space-y-6">
      <ApiProblemBanner
        problem={policyTypesQuery.problem ?? policiesQuery.problem ?? calendarQuery.problem}
        onRetry={() => {
          void policyTypesQuery.refetch();
          void policiesQuery.refetch();
          void calendarQuery.refetch();
        }}
      />

      {policiesQuery.isLoading || policyTypesQuery.isLoading ? (
        <Skeleton className="h-44 w-full" />
      ) : (
        <FormSection
          title="Workflow Policies"
          description="Named, versioned business and regulatory policies evaluated dynamically by workflows."
          actions={
            canOperate ? (
              <Button
                type="button"
                size="sm"
                className="gap-1.5"
                disabled={policyTypes.length === 0}
                onClick={() => openEditor(null)}
              >
                <Plus aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Create Policy</span>
              </Button>
            ) : null
          }
        >
          <DataTable
            variant="grid"
            columns={columns}
            data={policies}
            getRowId={(p) => p.id}
            onRowClick={(policy) => openEditor(policy)}
            ariaLabel="Registered workflow policies"
            emptyIcon={<ShieldCheck aria-hidden="true" className="h-6 w-6" />}
            emptyTitle="No policies configured yet"
          />
        </FormSection>
      )}

      <UtilityCalendarSection
        events={calendarQuery.data ?? []}
        isLoading={calendarQuery.isLoading}
        canOperate={canOperate}
        canAdmin={canAdmin}
        isMutating={createEvent.isPending || deleteEvent.isPending}
        deleteProblem={deleteEvent.data && !deleteEvent.data.ok ? deleteEvent.data.error : null}
        onResetDeleteProblem={() => deleteEvent.reset()}
        onCreate={async (cmd: CreateCalendarEventCommand) => {
          try {
            return (await createEvent.mutateAsync(cmd)).ok;
          } catch {
            return false;
          }
        }}
        onDelete={async (eventId, reason) => {
          try {
            return (await deleteEvent.mutateAsync({ eventId, reason })).ok;
          } catch {
            return false;
          }
        }}
      />

      <AuditedActionDialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open) {
            setDeleteTarget(null);
            deletePolicy.reset();
          }
        }}
        title="Delete Workflow Policy"
        description="Deleting a policy removes it permanently. Running workflows referencing its key will fail closed."
        targetLabel="Policy"
        targetId={deleteTarget?.name ?? ''}
        confirmLabel="Confirm Delete"
        confirmVariant="destructive"
        reasonPlaceholder="e.g. CHG-19204: Retired seasonal disconnect policy"
        isPending={deletePolicy.isPending}
        problem={deletePolicy.data && !deletePolicy.data.ok ? deletePolicy.data.error : null}
        onConfirm={async ({ reason }) => {
          if (!deleteTarget) return false;
          try {
            const res = await deletePolicy.mutateAsync({ policyId: deleteTarget.id, reason });
            return res.ok;
          } catch {
            return false;
          }
        }}
      />
    </div>
  );
}
