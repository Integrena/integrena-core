import {
  Button,
  ConfirmActionDialog,
  FormGrid,
  FormRow,
  FormSection,
  Input,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import { Power, Save, Trash2 } from 'lucide-react';
import React from 'react';
import {
  ConnectionAuthType,
  type ConnectionHealthItem,
  type ConnectionSpec,
  ConnectionStatus,
  getProtocolEndpointMeta,
} from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn } from '../../shared';
import { ConnectionMetadataHealthSection } from './ConnectionMetadataHealthSection';
import { useConnectionSettingsForm } from './use-connection-settings-form';

export interface ConnectionSettingsTabProps {
  readonly conn: ConnectionSpec;
  readonly health: ConnectionHealthItem | null;
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly onNavigate: CockpitNavigateFn;
}

export function ConnectionSettingsTab({
  conn,
  health,
  canOperate,
  canAdmin,
  onNavigate,
}: ConnectionSettingsTabProps): React.JSX.Element {
  const form = useConnectionSettingsForm(conn, onNavigate);
  const endpointMeta = getProtocolEndpointMeta(conn.protocol);
  const disabled = !canOperate || form.updateMutation.isPending;

  return (
    <div className="space-y-6">
      <ApiProblemBanner
        problem={form.problem}
        onRetry={() => {
          form.updateMutation.reset();
          form.deleteMutation.reset();
        }}
      />

      <form onSubmit={(e) => void form.handleSaveConnection(e)} className="space-y-6">
        <FormSection
          title="Connection Settings"
          actions={
            <div className="flex flex-wrap items-center gap-2">
              {canOperate ? (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={form.updateMutation.isPending}
                  onClick={form.handleToggleConnectionStatus}
                  className="gap-1.5"
                >
                  <Power aria-hidden="true" className="h-3.5 w-3.5" />
                  <span>{conn.status === ConnectionStatus.ACTIVE ? 'Deactivate' : 'Activate'}</span>
                </Button>
              ) : null}
              {canAdmin ? (
                <Button
                  type="button"
                  variant="destructiveGhost"
                  size="sm"
                  disabled={form.deleteMutation.isPending}
                  onClick={() => form.setDeleteDialogOpen(true)}
                  className="gap-1.5"
                >
                  <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
                  <span>Delete Connection</span>
                </Button>
              ) : null}
            </div>
          }
          footer={
            canOperate ? (
              <Button
                type="submit"
                size="sm"
                disabled={!form.connectionDirty || form.updateMutation.isPending}
                className="gap-1.5"
              >
                <Save aria-hidden="true" className="h-3.5 w-3.5" />
                <span>{form.updateMutation.isPending ? 'Saving...' : 'Save Changes'}</span>
              </Button>
            ) : undefined
          }
        >
          <FormGrid>
            <FormRow label="Connection Name" htmlFor="edit-conn-name" required>
              <Input
                id="edit-conn-name"
                value={form.draftName}
                disabled={disabled}
                onChange={(e) => form.setDraftName(e.target.value)}
                required
              />
            </FormRow>
            <FormRow label={endpointMeta.label} htmlFor="edit-conn-url" required>
              <Input
                id="edit-conn-url"
                type={endpointMeta.inputType}
                placeholder={endpointMeta.placeholder}
                value={form.draftEndpointUrl}
                disabled={disabled}
                onChange={(e) => form.setDraftEndpointUrl(e.target.value)}
                className="font-mono"
                required
              />
            </FormRow>
            <FormRow label="Auth Type" htmlFor="edit-conn-auth">
              <Select
                value={form.draftAuthType}
                disabled={disabled}
                onValueChange={(v) => {
                  const next = Object.values(ConnectionAuthType).find((item) => item === v);
                  if (next) form.setDraftAuthType(next);
                }}
              >
                <SelectTrigger id="edit-conn-auth">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {Object.values(ConnectionAuthType).map((val) => (
                    <SelectItem key={val} value={val}>
                      {val}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </FormRow>
            {form.requiresSecretRef ? (
              <FormRow label="Secret Reference Key" htmlFor="edit-conn-secret" required>
                <Input
                  id="edit-conn-secret"
                  value={form.draftSecretRef}
                  disabled={disabled}
                  onChange={(e) => form.setDraftSecretRef(e.target.value)}
                  placeholder="sap_isu_oauth"
                  className="font-mono"
                  required
                />
              </FormRow>
            ) : null}
            {form.requiresMtlsCert ? (
              <FormRow label="mTLS Certificate Path" htmlFor="edit-conn-mtls" required>
                <Input
                  id="edit-conn-mtls"
                  value={form.draftMtlsCertPath}
                  disabled={disabled}
                  onChange={(e) => form.setDraftMtlsCertPath(e.target.value)}
                  placeholder="client.crt"
                  className="font-mono"
                  required
                />
              </FormRow>
            ) : null}
          </FormGrid>
          {form.validationError ? (
            <div
              role="alert"
              className="rounded-md border border-status-critical-border bg-status-critical-bg px-3 py-2 text-xs font-medium text-status-critical-fg"
            >
              {form.validationError}
            </div>
          ) : null}
        </FormSection>
      </form>

      <ConnectionMetadataHealthSection conn={conn} health={health} />

      <ConfirmActionDialog
        open={form.deleteDialogOpen}
        onOpenChange={(open) => {
          if (!open) form.deleteMutation.reset();
          form.setDeleteDialogOpen(open);
        }}
        title="Delete Connection"
        description={
          <>
            Are you sure you want to delete{' '}
            <span className="font-semibold text-foreground">{conn.name}</span>? Historical entities
            and synced data remain preserved.
          </>
        }
        confirmLabel="Delete Connection"
        pendingLabel="Deleting..."
        isPending={form.deleteMutation.isPending}
        errorMessage={
          form.deleteMutation.data && !form.deleteMutation.data.ok
            ? form.deleteMutation.data.error.message || 'Failed to delete connection.'
            : null
        }
        onConfirm={() => void form.handleConfirmDelete()}
      />
    </div>
  );
}
