import { useEffect, useRef, useState } from 'react';
import { useDeleteConnection, useUpdateConnection } from '../../../application';
import {
  authTypeRequiresSecretRef,
  ConnectionAuthType,
  type ConnectionAuthTypeValue,
  type ConnectionSpec,
  ConnectionStatus,
  validateConnectionSpecFields,
} from '../../../domain';
import type { CockpitNavigateFn } from '../../shared';

export function useConnectionSettingsForm(conn: ConnectionSpec, onNavigate: CockpitNavigateFn) {
  const updateMutation = useUpdateConnection();
  const deleteMutation = useDeleteConnection();

  const [draftName, setDraftName] = useState(conn.name);
  const [draftEndpointUrl, setDraftEndpointUrl] = useState(conn.endpointUrl);
  const [draftAuthType, setDraftAuthType] = useState<ConnectionAuthTypeValue>(conn.authType);
  const [draftSecretRef, setDraftSecretRef] = useState(conn.secretRef ?? '');
  const [draftMtlsCertPath, setDraftMtlsCertPath] = useState(conn.mtlsCertPath ?? '');
  const [isConnectionFormDirty, setIsConnectionFormDirty] = useState(false);
  const [deleteDialogOpen, setDeleteDialogOpen] = useState(false);
  const [validationError, setValidationError] = useState<string | null>(null);

  const connVersion = `${conn.id}|${conn.updatedAtUtc}|${conn.name}|${conn.endpointUrl}|${conn.authType}|${conn.secretRef ?? ''}|${conn.mtlsCertPath ?? ''}`;
  const hydratedConnectionIdRef = useRef<string | null>(conn.id);
  const hydratedConnectionVersionRef = useRef<string | null>(connVersion);

  useEffect(() => {
    const isDifferentConnection = hydratedConnectionIdRef.current !== conn.id;
    if (
      !isDifferentConnection &&
      (isConnectionFormDirty || hydratedConnectionVersionRef.current === connVersion)
    ) {
      return;
    }
    hydratedConnectionIdRef.current = conn.id;
    hydratedConnectionVersionRef.current = connVersion;
    setDraftName(conn.name);
    setDraftEndpointUrl(conn.endpointUrl);
    setDraftAuthType(conn.authType);
    setDraftSecretRef(conn.secretRef ?? '');
    setDraftMtlsCertPath(conn.mtlsCertPath ?? '');
    if (isDifferentConnection) {
      setIsConnectionFormDirty(false);
    }
  }, [conn, connVersion, isConnectionFormDirty]);

  const requiresSecretRef = authTypeRequiresSecretRef(draftAuthType);
  const requiresMtlsCert = draftAuthType === ConnectionAuthType.MTLS;

  const connectionDirty = Boolean(
    draftName.trim() !== conn.name ||
      draftEndpointUrl.trim() !== conn.endpointUrl ||
      draftAuthType !== conn.authType ||
      (requiresSecretRef ? draftSecretRef.trim() !== (conn.secretRef ?? '') : false) ||
      (requiresMtlsCert ? draftMtlsCertPath.trim() !== (conn.mtlsCertPath ?? '') : false),
  );

  const problem =
    (updateMutation.data && !updateMutation.data.ok ? updateMutation.data.error : null) ??
    (deleteMutation.data && !deleteMutation.data.ok ? deleteMutation.data.error : null);

  const handleSaveConnection = async (event: React.FormEvent<HTMLFormElement>): Promise<void> => {
    event.preventDefault();
    setValidationError(null);
    updateMutation.reset();
    deleteMutation.reset();
    const error = validateConnectionSpecFields({
      protocol: conn.protocol,
      name: draftName,
      endpointUrl: draftEndpointUrl,
      authType: draftAuthType,
      secretRef: draftSecretRef,
      mtlsCertPath: draftMtlsCertPath,
    });
    if (error) {
      setValidationError(error);
      return;
    }
    const res = await updateMutation.mutateAsync({
      connectionId: conn.id,
      name: draftName.trim(),
      endpointUrl: draftEndpointUrl.trim(),
      authType: draftAuthType,
      secretRef: requiresSecretRef ? draftSecretRef.trim() || null : null,
      mtlsCertPath: requiresMtlsCert ? draftMtlsCertPath.trim() || null : null,
    });
    if (res.ok) {
      hydratedConnectionVersionRef.current = connVersion;
      setIsConnectionFormDirty(false);
    }
  };

  const handleToggleConnectionStatus = (): void => {
    updateMutation.reset();
    const nextStatus =
      conn.status === ConnectionStatus.ACTIVE
        ? ConnectionStatus.DISABLED
        : ConnectionStatus.ACTIVE;
    updateMutation.mutate({ connectionId: conn.id, status: nextStatus });
  };

  const handleConfirmDelete = async (): Promise<void> => {
    deleteMutation.reset();
    const res = await deleteMutation.mutateAsync(conn.id);
    if (res.ok) {
      setDeleteDialogOpen(false);
      onNavigate({ to: '/connections', tab: 'active' });
    }
  };

  return {
    updateMutation,
    deleteMutation,
    draftName,
    setDraftName: (value: string) => {
      setDraftName(value);
      setValidationError(null);
      setIsConnectionFormDirty(true);
    },
    draftEndpointUrl,
    setDraftEndpointUrl: (value: string) => {
      setDraftEndpointUrl(value);
      setValidationError(null);
      setIsConnectionFormDirty(true);
    },
    draftAuthType,
    setDraftAuthType: (value: ConnectionAuthTypeValue) => {
      setDraftAuthType(value);
      setValidationError(null);
      setIsConnectionFormDirty(true);
    },
    draftSecretRef,
    setDraftSecretRef: (value: string) => {
      setDraftSecretRef(value);
      setValidationError(null);
      setIsConnectionFormDirty(true);
    },
    draftMtlsCertPath,
    setDraftMtlsCertPath: (value: string) => {
      setDraftMtlsCertPath(value);
      setValidationError(null);
      setIsConnectionFormDirty(true);
    },
    requiresSecretRef,
    requiresMtlsCert,
    connectionDirty,
    validationError,
    problem,
    deleteDialogOpen,
    setDeleteDialogOpen,
    handleSaveConnection,
    handleToggleConnectionStatus,
    handleConfirmDelete,
  };
}
